"""Core MCP resources subscription broker with glob ACLs, debounce, and backpressure."""
import fnmatch
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple
from urllib.parse import urlparse


VALID_DROP_POLICIES = {"drop_oldest", "drop_newest"}


class ResourceBrokerError(ValueError):
    """Raised when broker configuration or workload payload is invalid."""


@dataclass(frozen=True)
class ClientPolicy:
    """Per-client ACL and queue backpressure configuration."""

    client_id: str
    allowed_globs: Tuple[str, ...]
    max_queue: int = 64
    debounce_ms: int = 250
    drop_policy: str = "drop_oldest"

    def allows(self, uri: str) -> bool:
        return any(fnmatch.fnmatchcase(uri, pattern) for pattern in self.allowed_globs)


@dataclass
class PendingUpdate:
    """Coalesced pending resource update for a single client and URI."""

    uri: str
    first_seen_ms: int
    last_seen_ms: int
    coalesced_count: int = 1
    version: Optional[str] = None

    def to_notification(self) -> Dict[str, Any]:
        params: Dict[str, Any] = {"uri": self.uri}
        if self.version is not None:
            params["_meta"] = {"version": self.version, "coalescedCount": self.coalesced_count}
        return {
            "jsonrpc": "2.0",
            "method": "notifications/resources/updated",
            "params": params,
        }


@dataclass(frozen=True)
class DeliveredNotification:
    """Emitted notification frame tagged with target client and coalesce stats."""

    client_id: str
    uri: str
    emitted_at_ms: int
    coalesced_count: int
    payload: Dict[str, Any]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "client_id": self.client_id,
            "uri": self.uri,
            "emitted_at_ms": self.emitted_at_ms,
            "coalesced_count": self.coalesced_count,
            "payload": self.payload,
        }


@dataclass(frozen=True)
class BrokerFinding:
    """Audit finding generated during subscribe/unsubscribe/publish operations."""

    code: str
    severity: str
    client_id: str
    uri: str
    message: str

    def to_dict(self) -> Dict[str, str]:
        return {
            "code": self.code,
            "severity": self.severity,
            "client_id": self.client_id,
            "uri": self.uri,
            "message": self.message,
        }


@dataclass
class BrokerMetrics:
    """Cumulative fan-out, coalescing, and backpressure drop counters."""

    total_subscribe_requests: int = 0
    total_subscribe_denied: int = 0
    total_unsubscribes: int = 0
    total_published: int = 0
    total_coalesced: int = 0
    total_delivered: int = 0
    total_dropped: int = 0
    dropped_by_client: Dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "total_subscribe_requests": self.total_subscribe_requests,
            "total_subscribe_denied": self.total_subscribe_denied,
            "total_unsubscribes": self.total_unsubscribes,
            "total_published": self.total_published,
            "total_coalesced": self.total_coalesced,
            "total_delivered": self.total_delivered,
            "total_dropped": self.total_dropped,
            "dropped_by_client": dict(sorted(self.dropped_by_client.items())),
        }


@dataclass(frozen=True)
class BrokerReport:
    """Summary report produced from a broker simulation or session replay."""

    valid: bool
    active_subscriptions: Dict[str, List[str]]
    delivered: List[DeliveredNotification]
    pending_count: int
    metrics: BrokerMetrics
    findings: List[BrokerFinding]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "valid": self.valid,
            "active_subscriptions": {k: sorted(v) for k, v in sorted(self.active_subscriptions.items())},
            "delivered": [d.to_dict() for d in self.delivered],
            "pending_count": self.pending_count,
            "metrics": self.metrics.to_dict(),
            "findings": [f.to_dict() for f in self.findings],
        }


def _validate_uri(uri: str) -> bool:
    if not isinstance(uri, str) or not uri.strip() or any(ch.isspace() for ch in uri):
        return False
    parsed = urlparse(uri)
    return bool(parsed.scheme) and (bool(parsed.netloc) or bool(parsed.path))


class SubscribeBroker:
    """In-memory MCP resources subscription broker with ACLs, debounce, and bounded queues."""

    def __init__(self) -> None:
        self._policies: Dict[str, ClientPolicy] = {}
        self._subscriptions: Dict[str, Set[str]] = {}
        self._queues: Dict[str, List[PendingUpdate]] = {}
        self._findings: List[BrokerFinding] = []
        self._metrics = BrokerMetrics()

    @property
    def metrics(self) -> BrokerMetrics:
        return self._metrics

    @property
    def findings(self) -> List[BrokerFinding]:
        return list(self._findings)

    def register_client(
        self,
        client_id: str,
        allowed_globs: Sequence[str],
        max_queue: int = 64,
        debounce_ms: int = 250,
        drop_policy: str = "drop_oldest",
    ) -> ClientPolicy:
        if not isinstance(client_id, str) or not client_id.strip():
            raise ResourceBrokerError("client_id must be a non-empty string")
        if not isinstance(allowed_globs, (list, tuple)) or any(not isinstance(g, str) or not g for g in allowed_globs):
            raise ResourceBrokerError("allowed_globs must be a sequence of non-empty strings")
        if isinstance(max_queue, bool) or not isinstance(max_queue, int) or max_queue <= 0:
            raise ResourceBrokerError("max_queue must be a positive integer")
        if isinstance(debounce_ms, bool) or not isinstance(debounce_ms, int) or debounce_ms < 0:
            raise ResourceBrokerError("debounce_ms must be a non-negative integer")
        if drop_policy not in VALID_DROP_POLICIES:
            raise ResourceBrokerError(f"drop_policy must be one of {sorted(VALID_DROP_POLICIES)}")

        policy = ClientPolicy(
            client_id=client_id.strip(),
            allowed_globs=tuple(allowed_globs),
            max_queue=max_queue,
            debounce_ms=debounce_ms,
            drop_policy=drop_policy,
        )
        self._policies[policy.client_id] = policy
        self._subscriptions.setdefault(policy.client_id, set())
        self._queues.setdefault(policy.client_id, [])
        return policy

    def subscribe(self, client_id: str, uri: str) -> bool:
        self._metrics.total_subscribe_requests += 1
        if client_id not in self._policies:
            self._metrics.total_subscribe_denied += 1
            self._findings.append(
                BrokerFinding("UNKNOWN_CLIENT", "error", client_id, uri, f"Client '{client_id}' is not registered")
            )
            return False
        if not _validate_uri(uri):
            self._metrics.total_subscribe_denied += 1
            self._findings.append(
                BrokerFinding("INVALID_RESOURCE_URI", "error", client_id, str(uri), f"Malformed resource URI '{uri}'")
            )
            return False

        policy = self._policies[client_id]
        if not policy.allows(uri):
            self._metrics.total_subscribe_denied += 1
            self._findings.append(
                BrokerFinding(
                    "URI_ACL_DENIED",
                    "error",
                    client_id,
                    uri,
                    f"Client '{client_id}' is not authorized by URI glob ACL to subscribe to '{uri}'",
                )
            )
            return False

        self._subscriptions[client_id].add(uri)
        return True

    def unsubscribe(self, client_id: str, uri: str) -> bool:
        if client_id not in self._policies:
            self._findings.append(
                BrokerFinding("UNKNOWN_CLIENT", "error", client_id, uri, f"Client '{client_id}' is not registered")
            )
            return False
        subs = self._subscriptions[client_id]
        removed = uri in subs
        subs.discard(uri)
        self._queues[client_id] = [item for item in self._queues[client_id] if item.uri != uri]
        if removed:
            self._metrics.total_unsubscribes += 1
        else:
            self._findings.append(
                BrokerFinding(
                    "UNSUBSCRIBE_NOT_FOUND",
                    "warning",
                    client_id,
                    uri,
                    f"Client '{client_id}' unsubscribed from '{uri}' without an active subscription",
                )
            )
        return removed

    def publish_update(self, uri: str, timestamp_ms: int, version: Optional[str] = None) -> int:
        if not _validate_uri(uri):
            raise ResourceBrokerError(f"Malformed resource URI '{uri}'")
        if isinstance(timestamp_ms, bool) or not isinstance(timestamp_ms, int) or timestamp_ms < 0:
            raise ResourceBrokerError("timestamp_ms must be a non-negative integer")

        self._metrics.total_published += 1
        enqueued_or_coalesced = 0
        for client_id in sorted(self._subscriptions):
            if uri not in self._subscriptions[client_id]:
                continue
            policy = self._policies[client_id]
            queue = self._queues[client_id]
            existing = next((item for item in queue if item.uri == uri), None)
            if existing is not None and (timestamp_ms - existing.last_seen_ms) <= policy.debounce_ms:
                existing.last_seen_ms = max(existing.last_seen_ms, timestamp_ms)
                existing.coalesced_count += 1
                if version is not None:
                    existing.version = version
                self._metrics.total_coalesced += 1
                enqueued_or_coalesced += 1
                continue

            if len(queue) >= policy.max_queue:
                self._metrics.total_dropped += 1
                self._metrics.dropped_by_client[client_id] = self._metrics.dropped_by_client.get(client_id, 0) + 1
                self._findings.append(
                    BrokerFinding(
                        "BACKPRESSURE_DROP",
                        "warning",
                        client_id,
                        uri,
                        f"Client '{client_id}' queue full ({policy.max_queue}); applied {policy.drop_policy}",
                    )
                )
                if policy.drop_policy == "drop_newest":
                    continue
                queue.pop(0)

            queue.append(
                PendingUpdate(
                    uri=uri,
                    first_seen_ms=timestamp_ms,
                    last_seen_ms=timestamp_ms,
                    coalesced_count=1,
                    version=version,
                )
            )
            enqueued_or_coalesced += 1
        return enqueued_or_coalesced

    def flush(self, now_ms: int, force: bool = False) -> List[DeliveredNotification]:
        if isinstance(now_ms, bool) or not isinstance(now_ms, int) or now_ms < 0:
            raise ResourceBrokerError("now_ms must be a non-negative integer")
        delivered: List[DeliveredNotification] = []
        for client_id in sorted(self._queues):
            policy = self._policies[client_id]
            remaining: List[PendingUpdate] = []
            for item in self._queues[client_id]:
                if force or (now_ms - item.last_seen_ms) >= policy.debounce_ms:
                    note = DeliveredNotification(
                        client_id=client_id,
                        uri=item.uri,
                        emitted_at_ms=now_ms,
                        coalesced_count=item.coalesced_count,
                        payload=item.to_notification(),
                    )
                    delivered.append(note)
                    self._metrics.total_delivered += 1
                else:
                    remaining.append(item)
            self._queues[client_id] = remaining
        return delivered

    def active_subscriptions(self) -> Dict[str, List[str]]:
        return {cid: sorted(uris) for cid, uris in sorted(self._subscriptions.items())}

    def pending_count(self) -> int:
        return sum(len(q) for q in self._queues.values())


def simulate_broker_workload(payload: Dict[str, Any]) -> BrokerReport:
    """Replay a declarative MCP resource subscription workload and emit audit report."""
    if not isinstance(payload, dict):
        raise ResourceBrokerError("workload payload must be a JSON object")

    clients = payload.get("clients")
    actions = payload.get("actions")
    if not isinstance(clients, list) or not isinstance(actions, list):
        raise ResourceBrokerError("workload must contain 'clients' and 'actions' lists")

    broker = SubscribeBroker()
    for client in clients:
        if not isinstance(client, dict):
            raise ResourceBrokerError("each client entry must be an object")
        broker.register_client(
            client_id=client.get("client_id", ""),
            allowed_globs=client.get("allowed_globs", []),
            max_queue=client.get("max_queue", 64),
            debounce_ms=client.get("debounce_ms", 250),
            drop_policy=client.get("drop_policy", "drop_oldest"),
        )

    delivered: List[DeliveredNotification] = []
    for action in actions:
        if not isinstance(action, dict):
            raise ResourceBrokerError("each action entry must be an object")
        op = str(action.get("op", "")).strip().lower()
        if op == "subscribe":
            broker.subscribe(str(action.get("client_id", "")), str(action.get("uri", "")))
        elif op == "unsubscribe":
            broker.unsubscribe(str(action.get("client_id", "")), str(action.get("uri", "")))
        elif op == "publish":
            broker.publish_update(
                str(action.get("uri", "")),
                action.get("timestamp_ms", 0),
                version=action.get("version"),
            )
        elif op == "flush":
            delivered.extend(broker.flush(action.get("timestamp_ms", 0), force=bool(action.get("force", False))))
        else:
            raise ResourceBrokerError(f"Unsupported broker action op '{op}'")

    has_error = any(f.severity == "error" for f in broker.findings)
    return BrokerReport(
        valid=not has_error,
        active_subscriptions=broker.active_subscriptions(),
        delivered=delivered,
        pending_count=broker.pending_count(),
        metrics=broker.metrics,
        findings=broker.findings,
    )
