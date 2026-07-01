"""
dataflow/semantic/symbol_table.py
----------------------------------
Core data structures for the semantic analysis phase:
  FieldType    — type of a single column
  Schema       — typed column map at a point in the dataflow
  PipelineMode — DATA or STATE
  NodeKind     — what kind of node a name refers to (name -> type)
  NodeDescriptor — everything known about a declared node
  SymbolTable  — all declared nodes and edges, built during first pass
"""

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Optional



class FieldType(Enum):
    DOUBLE    = auto()
    LONG      = auto()
    STRING    = auto()
    BOOLEAN   = auto()
    TIMESTAMP = auto()
    UNKNOWN   = auto()

    @staticmethod
    def from_grammar(text: str) -> 'FieldType':
        return {
            'DOUBLE':      FieldType.DOUBLE,
            'LONG':        FieldType.LONG,
            'STRING_TYPE': FieldType.STRING,
            'BOOLEAN':     FieldType.BOOLEAN,
            'TIMESTAMP':   FieldType.TIMESTAMP,
        }.get(text, FieldType.UNKNOWN)

    def is_numeric(self) -> bool:
        return self in (FieldType.DOUBLE, FieldType.LONG)

    def __str__(self) -> str:
        return self.name



@dataclass
class Schema:
    """Ordered map of column name → FieldType."""
    columns: dict[str, FieldType] = field(default_factory=dict)

    @staticmethod
    def empty() -> 'Schema':
        return Schema(columns={})

    def has(self, name: str) -> bool:
        return name in self.columns

    def get_type(self, name: str) -> Optional[FieldType]:
        return self.columns.get(name)

    def add(self, name: str, ftype: FieldType) -> 'Schema':
        """Return a new schema with the added/overwritten column."""
        new_cols = dict(self.columns)
        new_cols[name] = ftype
        return Schema(columns=new_cols)

    def keep_only(self, names: list[str]) -> 'Schema':
        """Return a new schema keeping only the named columns."""
        return Schema(columns={n: self.columns[n] for n in names if n in self.columns})

    def merge(self, other: 'Schema', dedup_key: Optional[str] = None) -> 'Schema':
        """
        Merge two schemas (join output).
        dedup_key: column name present in both — keep only the left copy.
        """
        new_cols = dict(self.columns)
        for name, ftype in other.columns.items():
            if name == dedup_key:
                continue
            new_cols[name] = ftype
        return Schema(columns=new_cols)

    def is_subset_of(self, other: 'Schema') -> bool:
        """True if every column in self exists in other with the same type."""
        for name, ftype in self.columns.items():
            if not other.has(name) or other.get_type(name) != ftype:
                return False
        return True

    def __repr__(self) -> str:
        cols = ', '.join(f"{n}: {t}" for n, t in self.columns.items())
        return f"{{{cols}}}"



class PipelineMode(Enum):
    DATA  = auto()
    STATE = auto()

    @staticmethod
    def from_grammar(text: str) -> 'PipelineMode':
        return PipelineMode.DATA if text == 'DATA' else PipelineMode.STATE

    def __str__(self) -> str:
        return self.name



class NodeKind(Enum):
    PRODUCER      = auto()
    CONSUMER      = auto()
    FILTER        = auto()
    DERIVE        = auto()
    SELECT        = auto()
    WINDOW        = auto()
    AGGREGATE     = auto()
    JOIN          = auto()
    MAP_TO_STATE  = auto()
    MAP_TO_DATA   = auto()



@dataclass
class NodeDescriptor:
    name:             str
    kind:             NodeKind
    ctx:              object                   
    mode:             Optional[PipelineMode]  = None
    schema:           Optional[Schema]        = None   
    inferred_schema:  Optional[Schema]        = None   
    inferred_mode:    Optional[PipelineMode]  = None   



@dataclass
class SymbolTable:
    """
    Built during the first listener pass.
    Maps node names → NodeDescriptor.
    Stores edges as (from_node, to_node, Optional[schedule]) tuples.
    """
    nodes: dict[str, NodeDescriptor]             = field(default_factory=dict)
    edges: list[tuple[str, str, Optional[str]]]  = field(default_factory=list)

    def declare(self, descriptor: NodeDescriptor) -> Optional[str]:
        """Register a node. Returns error string if name already declared."""
        if descriptor.name in self.nodes:
            return f"duplicate name '{descriptor.name}'"
        self.nodes[descriptor.name] = descriptor
        return None

    def add_edge(self, from_node: str, to_node: str,
                 schedule: Optional[str] = None) -> None:
        self.edges.append((from_node, to_node, schedule))

    def get(self, name: str) -> Optional[NodeDescriptor]:
        return self.nodes.get(name)

    def producers(self) -> list[NodeDescriptor]:
        return [n for n in self.nodes.values() if n.kind == NodeKind.PRODUCER]

    def consumers(self) -> list[NodeDescriptor]:
        return [n for n in self.nodes.values() if n.kind == NodeKind.CONSUMER]

    def action_components(self) -> list[NodeDescriptor]:
        return [n for n in self.nodes.values()
                if n.kind not in (NodeKind.PRODUCER, NodeKind.CONSUMER)]
