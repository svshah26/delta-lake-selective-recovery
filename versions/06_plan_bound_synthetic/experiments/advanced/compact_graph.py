"""Experimental event-hyperedge index; equivalent reachability without R*W expansion."""
from collections import defaultdict

class CompactCausalGraph:
    def __init__(self):
        self.readers = defaultdict(list)
        self.outputs = []

    def add_event(self, event):
        index = len(self.outputs)
        self.outputs.append(frozenset(event.write_set))
        for entity in event.read_set:
            self.readers[entity].append(index)

    def descendants(self, roots):
        seen = set(roots)
        pending = list(seen)
        visited = set()
        while pending:
            for index in self.readers.get(pending.pop(), ()):
                if index in visited:
                    continue
                visited.add(index)
                new = self.outputs[index] - seen
                seen.update(new)
                pending.extend(new)
        return seen
