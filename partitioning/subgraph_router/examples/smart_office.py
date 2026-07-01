"""
examples/smart_office.py
------------------------
Produces an Assignments proto (.pb) for the SmartOfficeBuilding dataflow.
Run this once to generate the assignments file, then pass it to the router.

Usage:
  python3 examples/smart_office.py --output=<file.pb>

Engine assignments:
  SPARK_STREAMING — real-time temperature path, overload alerts, windowed
                    aggregation (HourlyWindow/HourlyStats), and power-peak
                    state tracking (RoomPeakPower)
  SPARK_BATCH     — downstream power-cost derivation and peak-power stream
                    (PowerWithCost, PeakPowerStream)
  POSTGRESQL_MV   — room peak temperature (RoomPeakTemp) and energy-tariff
                    alert path (TariffUpdates, HighTariffAlert)

Cross-partition edges (→ handoff channels injected):
  TempEnriched  (SPARK_STREAMING) → RoomPeakTemp  (POSTGRESQL_MV)
  RoomPeakPower (SPARK_STREAMING) → PowerWithCost (SPARK_BATCH)
"""

from __future__ import annotations
import sys
import os

_here        = os.path.dirname(os.path.abspath(__file__))
_router_root = os.path.join(_here, '..')

sys.path.insert(0, os.path.join(_router_root, 'proto', 'generated'))
sys.path.insert(0, os.path.join(_router_root, '..', 'dataflow_project', 'proto', 'generated'))

import assignment_pb2 as asgn


def _engine(node_id: str, engine: int) -> asgn.EngineAssignment:
    ea = asgn.EngineAssignment()
    ea.node_id = node_id
    ea.engine  = engine
    return ea


def _storage(node_id: str, system: int, resource_name: str) -> asgn.StorageAssignment:
    sa = asgn.StorageAssignment()
    sa.node_id       = node_id
    sa.storage       = system
    sa.resource_name = resource_name
    return sa


def build_assignments() -> asgn.Assignments:
    SS  = asgn.SPARK_STREAMING
    SB  = asgn.SPARK_BATCH
    PG  = asgn.POSTGRESQL_MV
    KFK = asgn.KAFKA
    KV  = asgn.KEY_VALUE_STORE

    a = asgn.Assignments()

    a.engine.dataflow_name = 'SmartOfficeBuilding'
    a.engine.engine_assignments.extend([
        # temperature path (real-time)
        _engine('TempWithMetrics', SS),
        _engine('DropSensorID',    SS),
        _engine('TempEnriched',    SS),
        _engine('ComfortBreach',   SS),
        # overload alerts (real-time)
        _engine('OverloadDetected', SS),
        # windowed aggregation (real-time streaming)
        _engine('HourlyWindow', SS),
        _engine('HourlyStats',  SS),
        # power-peak state tracking (real-time; downstream goes to batch)
        _engine('RoomPeakPower', SS),
        # downstream power-cost derivation and peak-power stream (batch)
        _engine('PowerWithCost',   SB),   # cross-partition: SS → SB
        _engine('PeakPowerStream', SB),
        # room peak temperature → materialized view (cross-partition: SS → PG)
        _engine('RoomPeakTemp', PG),
        # energy-tariff alert path → materialized view
        _engine('TariffUpdates',   PG),
        _engine('HighTariffAlert', PG),
    ])

    a.storage.extend([
        # producers
        _storage('PowerMeters',  KFK, 'power-meters'),
        _storage('TempSensors',  KFK, 'temp-sensors'),
        _storage('RoomCatalog',  KV,  'room-catalog'),
        _storage('EnergyTariff', KV,  'energy-tariff'),
        # consumers
        _storage('ComfortAlerts',   KFK, 'comfort-alerts'),
        _storage('TempStateStore',  KV,  'temp-state-store'),
        _storage('TariffAlerts',    KFK, 'tariff-alerts'),
        _storage('OverloadAlerts',  KFK, 'overload-alerts'),
        _storage('EnergyDashboard', KFK, 'energy-dashboard'),
        _storage('PeakPowerStore',  KV,  'peak-power-store'),
        _storage('PeakPowerReport', KFK, 'peak-power-report'),
    ])

    return a


if __name__ == '__main__':
    output_path = 'smart_office_assignments.pb'
    for arg in sys.argv[1:]:
        if arg.startswith('--output='):
            output_path = arg[len('--output='):]

    assignments = build_assignments()

    with open(output_path, 'wb') as f:
        f.write(assignments.SerializeToString())

    print(f"Assignments written to: {output_path}")
    print(f"  dataflow  : {assignments.engine.dataflow_name}")
    print(f"  engines   : {len(assignments.engine.engine_assignments)}")
    print(f"  storage   : {len(assignments.storage)}")
