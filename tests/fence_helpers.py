"""Exercise the real SQLite rendezvous without running a broker."""

from concurrent.futures import ThreadPoolExecutor

PROJECTIONS = ("neo4j", "clickhouse")
POSITION = (0, 7)


def meet(fence, peer, projection, permit, coordinates=POSITION):
    """Leave the caller's ticket in this thread, on this Fence instance."""
    first, second = PROJECTIONS
    other = {first: second, second: first}[projection]
    with ThreadPoolExecutor(max_workers=1) as pool:
        waiting = pool.submit(peer.await_peer, other, permit, *coordinates)
        fence.await_peer(projection, permit, *coordinates)
        waiting.result(timeout=peer.peer_timeout + 5)


def apply_delivery(fence, projection, permit, effect, coordinates=POSITION):
    """Reacquire a ticket for a continuation or an exact replay."""
    fence.await_peer(projection, permit, *coordinates)
    return fence.apply(projection, permit, effect)
