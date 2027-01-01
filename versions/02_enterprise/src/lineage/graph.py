from dataclasses import dataclass, field
from typing import Dict, Set, Iterable
from .metadata import EventMetadata

@dataclass
class CausalGraph:
    edges: Dict[str, Set[str]] = field(default_factory=dict)
    def add_event(self, event: EventMetadata) -> None:
        for src in event.read_set:
            self.edges.setdefault(src, set()).update(event.write_set)
    def descendants(self, roots: Iterable[str]) -> Set[str]:
        seen, stack = set(roots), list(roots)
        while stack:
            node = stack.pop()
            for nxt in self.edges.get(node, set()):
                if nxt not in seen:
                    seen.add(nxt); stack.append(nxt)
        return seen
