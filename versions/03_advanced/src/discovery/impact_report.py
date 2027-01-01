def build_impact_report(scope):
    return {
      "starting_table":scope.root.table_name,
      "root_event_id":scope.root.event_id,
      "root_version":scope.root.version,
      "root_timestamp":str(scope.root.timestamp),
      "root_entities":sorted(scope.root_entities),
      "impacted_tables":sorted(scope.impacted_tables),
      "impacted_entities":sorted(scope.impacted_entities),
      "impacted_table_count":len(scope.impacted_tables),
      "impacted_entity_count":len(scope.impacted_entities),
    }

def print_impact_report(scope):
    r=build_impact_report(scope)
    print("Starting table       :",r["starting_table"])
    print("Root event           :",r["root_event_id"])
    print("Root Delta version   :",r["root_version"])
    print("Root timestamp       :",r["root_timestamp"])
    print("Impacted tables      :",r["impacted_table_count"])
    for x in r["impacted_tables"]: print("  -",x)
    print("Impacted entities    :",r["impacted_entity_count"])
    for x in r["impacted_entities"]: print("  -",x)
