"""在同一商品的原生 pu → u 有向邊上尋找兩條深度鏈的分岔與匯合。"""
import heapq


def reachable_update(start, end, edges, spot=False):
    # 按 u 遞增掃描同商品的非重置更新。期貨跟原生前序，現貨用 [U,u] 銜接。
    reachable = {start}
    furthest = start
    for u, previous, first in edges:
        if previous is None:
            linked = spot and first is not None and first <= furthest + 1 <= u
        else:
            linked = previous in reachable
        if linked:
            if u == end:
                return end
            reachable.add(u)
            furthest = u
    return furthest


def common_anchor(start, end, neighbors, direction):
    # 依序號沿同一方向展開兩端；一邊走盡即可結束，只保留尚未展開的節點。
    frontier = [(direction * start, 0), (direction * end, 1)]
    heapq.heapify(frontier)
    pending = [{start}, {end}]
    while all(pending):
        value, side = heapq.heappop(frontier)
        node = direction * value
        pending[side].remove(node)
        for other in neighbors(node):
            if (other - node) * direction <= 0:
                continue
            if other in pending[1-side]:
                return other
            if other not in pending[side]:
                pending[side].add(other)
                heapq.heappush(frontier, (direction * other, side))
    return None


def observed_anchors(start, end, parents, children):
    # 尚無共同前序時，新出現的較大更新不會補足這項證據。
    before = common_anchor(start, end, parents, -1)
    if before is None or before >= start:
        return None, None
    after = common_anchor(start, end, children, 1)
    return before, after if after is not None and after > end else None


def fork_anchors(start, end, parents, children):
    # 單獨的共同起點或終點都不足以證明中間有兩條完整路徑。
    before, after = observed_anchors(start,end,parents,children)
    if after is not None:
        return before,after
