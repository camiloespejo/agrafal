import type { EdgeInfo, LayoutDirection, NodeInfo, WorkflowGraphInfo } from './types';

export const NODE_WIDTH = 228;
export const NODE_HEIGHT = 86;

export interface PositionedNode {
  node: NodeInfo;
  x: number;
  y: number;
  layer: number;
}

export interface PositionedEdge {
  edge: EdgeInfo;
  path: string;
  labelX: number;
  labelY: number;
}

export interface GraphLayout {
  nodes: PositionedNode[];
  edges: PositionedEdge[];
  width: number;
  height: number;
}

/**
 * Pure topological layered DAG layout with barycenter ordering.
 * Produces clean, deterministic coordinates for both LR and TD directions.
 */
export function computeDagLayout(
  graph: WorkflowGraphInfo,
  direction: LayoutDirection,
): GraphLayout {
  if (graph.nodes.length === 0) {
    return { nodes: [], edges: [], width: 400, height: 240 };
  }

  const incoming = new Map<string, string[]>();
  const outgoing = new Map<string, string[]>();
  const inDegree = new Map<string, number>();

  for (const n of graph.nodes) {
    incoming.set(n.id, []);
    outgoing.set(n.id, []);
    inDegree.set(n.id, 0);
  }

  for (const e of graph.edges) {
    outgoing.get(e.from)?.push(e.to);
    incoming.get(e.to)?.push(e.from);
    inDegree.set(e.to, (inDegree.get(e.to) ?? 0) + 1);
  }

  // Kahn's topological pass + longest-path layer assignment
  const queue: string[] = [];
  const layerOf = new Map<string, number>();

  for (const n of graph.nodes) {
    if ((inDegree.get(n.id) ?? 0) === 0) {
      queue.push(n.id);
      layerOf.set(n.id, 0);
    }
  }

  let head = 0;
  while (head < queue.length) {
    const curr = queue[head++];
    const currLayer = layerOf.get(curr) ?? 0;

    for (const next of outgoing.get(curr) ?? []) {
      const candidate = currLayer + 1;
      if (candidate > (layerOf.get(next) ?? 0)) {
        layerOf.set(next, candidate);
      }
      const rem = (inDegree.get(next) ?? 1) - 1;
      inDegree.set(next, rem);
      if (rem === 0) {
        queue.push(next);
      }
    }
  }

  // Group nodes by layer
  const byLayer = new Map<number, NodeInfo[]>();
  let maxLayer = 0;
  for (const n of graph.nodes) {
    const l = layerOf.get(n.id) ?? 0;
    if (l > maxLayer) maxLayer = l;
    const list = byLayer.get(l) ?? [];
    list.push(n);
    byLayer.set(l, list);
  }

  // One barycenter pass to minimize edge crossings
  const orderIndex = new Map<string, number>();
  for (let l = 0; l <= maxLayer; l++) {
    const list = byLayer.get(l) ?? [];
    if (l > 0) {
      list.sort((a, b) => {
        const avg = (id: string) => {
          const parents = incoming.get(id) ?? [];
          if (parents.length === 0) return 0;
          const sum = parents.reduce((acc, p) => acc + (orderIndex.get(p) ?? 0), 0);
          return sum / parents.length;
        };
        return avg(a.id) - avg(b.id) || a.index - b.index;
      });
    }
    list.forEach((n, idx) => orderIndex.set(n.id, idx));
    byLayer.set(l, list);
  }

  const gapX = direction === 'LR' ? 92 : 44;
  const gapY = direction === 'LR' ? 38 : 80;
  const pad = 48;

  // Measure widest / tallest layer to center sibling lanes nicely
  let maxCountInLayer = 1;
  for (let l = 0; l <= maxLayer; l++) {
    maxCountInLayer = Math.max(maxCountInLayer, (byLayer.get(l) ?? []).length);
  }

  const totalCrossSpan =
    direction === 'LR'
      ? maxCountInLayer * NODE_HEIGHT + (maxCountInLayer - 1) * gapY
      : maxCountInLayer * NODE_WIDTH + (maxCountInLayer - 1) * gapX;

  const positioned = new Map<string, PositionedNode>();
  const positionedNodes: PositionedNode[] = [];

  for (let l = 0; l <= maxLayer; l++) {
    const list = byLayer.get(l) ?? [];
    const layerSpan =
      direction === 'LR'
        ? list.length * NODE_HEIGHT + Math.max(0, list.length - 1) * gapY
        : list.length * NODE_WIDTH + Math.max(0, list.length - 1) * gapX;
    const crossOffset = (totalCrossSpan - layerSpan) / 2;

    list.forEach((node, idx) => {
      const x =
        direction === 'LR'
          ? pad + l * (NODE_WIDTH + gapX)
          : pad + crossOffset + idx * (NODE_WIDTH + gapX);
      const y =
        direction === 'LR'
          ? pad + crossOffset + idx * (NODE_HEIGHT + gapY)
          : pad + l * (NODE_HEIGHT + gapY);

      const item: PositionedNode = { node, x, y, layer: l };
      positioned.set(node.id, item);
      positionedNodes.push(item);
    });
  }

  const positionedEdges: PositionedEdge[] = [];
  for (const edge of graph.edges) {
    const src = positioned.get(edge.from);
    const dst = positioned.get(edge.to);
    if (!src || !dst) continue;

    if (direction === 'LR') {
      const sx = src.x + NODE_WIDTH;
      const sy = src.y + NODE_HEIGHT / 2;
      const tx = dst.x;
      const ty = dst.y + NODE_HEIGHT / 2;
      const ctrl = Math.max(36, Math.abs(tx - sx) * 0.48);
      const path = `M ${sx} ${sy} C ${sx + ctrl} ${sy}, ${tx - ctrl} ${ty}, ${tx} ${ty}`;
      positionedEdges.push({
        edge,
        path,
        labelX: (sx + tx) / 2,
        labelY: (sy + ty) / 2 - 8,
      });
    } else {
      const sx = src.x + NODE_WIDTH / 2;
      const sy = src.y + NODE_HEIGHT;
      const tx = dst.x + NODE_WIDTH / 2;
      const ty = dst.y;
      const ctrl = Math.max(32, Math.abs(ty - sy) * 0.48);
      const path = `M ${sx} ${sy} C ${sx} ${sy + ctrl}, ${tx} ${ty - ctrl}, ${tx} ${ty}`;
      positionedEdges.push({
        edge,
        path,
        labelX: (sx + tx) / 2 + 12,
        labelY: (sy + ty) / 2,
      });
    }
  }

  const width =
    direction === 'LR'
      ? pad * 2 + (maxLayer + 1) * NODE_WIDTH + maxLayer * gapX
      : pad * 2 + totalCrossSpan;
  const height =
    direction === 'LR'
      ? pad * 2 + totalCrossSpan
      : pad * 2 + (maxLayer + 1) * NODE_HEIGHT + maxLayer * gapY;

  return {
    nodes: positionedNodes,
    edges: positionedEdges,
    width,
    height,
  };
}
