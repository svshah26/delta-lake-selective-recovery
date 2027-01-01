from __future__ import annotations
from uuid import uuid4
from src.framework.request import RecoveryRequest
from src.framework.result import RecoveryResult
from src.scope.table_registry import resolve_scope
from src.discovery.event_discovery import find_candidates
from src.safety.prerequisite_checker import cdf_enabled
from src.cdf.change_discovery import discover_update_changes
from src.safety.conflict_checker import find_same_cell_conflicts
from src.safety.approval import confirm_candidate, approve_recovery
from src.recovery.planner import RecoveryPlan
from src.recovery.executor import execute_cell_restore
from src.recovery.validator import validate_restored
from src.reporting.evidence_report import write_report
from src.discovery.fault_scope import find_fault_candidates
from src.causal.integration import build_causal_preview, print_causal_preview
from src.causal.execution_plan import build_execution_plan
from src.causal.executor import execute_causal_plan
from src.scope.scope import DeltaTarget
from src.recovery.provenance import build_recovery_metadata
from src.reporting.causal_evidence_report import write_causal_report
from src.safety.deployment import DeploymentProfile, VersionFence, snapshot_versions, runtime_capabilities

class SelectiveRecoveryFramework:
    def __init__(self,spark,config_dir="config/applications",default_key_columns=("ROWID",),candidate_window_minutes=15,max_changed_rows=10000):
        self.spark=spark; self.config_dir=config_dir; self.default_keys=tuple(default_key_columns)
        self.window=candidate_window_minutes; self.max_changed_rows=max_changed_rows

    def recover(self,*,estimated_fault_time,table=None,database=None,roots=None,application=None,dry_run=False):
        req=RecoveryRequest(estimated_fault_time,table,database,tuple(roots or ()),application,dry_run); req.validate()
        run_id=str(uuid4()); scope_type,targets,cfg=resolve_scope(self.spark,req,self.config_dir)
        window=cfg.candidate_window_minutes if cfg else self.window; maxrows=cfg.max_changed_rows if cfg else self.max_changed_rows
        candidates=find_candidates(self.spark,targets,estimated_fault_time,window)
        print(f"\nScope: {scope_type} | Delta tables discovered: {len(targets)} | Candidate events: {len(candidates)}")
        if not candidates:
            return self._finish(run_id,scope_type,targets,candidates,[],[],"ABSTAIN",{"reason":"No data-changing commit in candidate window"})
        # Candidate confirmation is intentionally human-governed. For broad scope, inspect each plausible event.
        confirmed=[]
        for candidate_number, c in enumerate(candidates, start=1):
            print(
                f"  [{candidate_number}] {c.target.identifier} "
                f"V{c.version} {c.operation} {c.timestamp} "
                f"distance={c.distance_seconds:.1f}s"
            )
            if scope_type=="table":
                if confirm_candidate(c):
                    confirmed=[c]
                break
        if scope_type!="table":
            print("\nBroad-scope discovery does not infer business fault from timestamp alone.")
            raw=input("Enter confirmed faulty candidate numbers from the list above (comma-separated), or press Enter to ABSTAIN: ").strip()
            if raw:
                # list numbering is based on full candidate list, not confirmed count
                for part in raw.split(','):
                    i=int(part.strip())-1
                    if 0<=i<len(candidates): confirmed.append(candidates[i])
        if not confirmed:
            return self._finish(run_id,scope_type,targets,candidates,[],[],"ABSTAIN",{"reason":"No root event confirmed"})
        plans=[]; abstained=[]; previews=[]
        for c in confirmed:
            if not cdf_enabled(self.spark,c.target): abstained.append(c.target.identifier); continue
            keys=list(c.target.key_columns or self.default_keys)
            try: cs=discover_update_changes(self.spark,c.target,c.version,keys,maxrows)
            except Exception as e: abstained.append(c.target.identifier); previews.append({"table":c.target.identifier,"reason":str(e)}); continue
            if cs.unsupported_types or not cs.changes:
                abstained.append(c.target.identifier); previews.append({"table":c.target.identifier,"reason":f"Unsupported/no update pairs: {sorted(cs.unsupported_types)}"}); continue
            try: conflicts=find_same_cell_conflicts(self.spark,cs)
            except Exception as e: abstained.append(c.target.identifier); previews.append({"table":c.target.identifier,"reason":str(e)}); continue
            if conflicts:
                abstained.append(c.target.identifier); previews.append({"table":c.target.identifier,"reason":f"Later same-cell conflict on {len(conflicts)} cells"}); continue
            plan=RecoveryPlan(c.target,c.version,tuple(keys),cs.changes); plans.append(plan)
            previews.append({"table":c.target.identifier,"version":c.version,"changed_records":len(cs.changed_keys),"changed_columns":sorted(cs.changed_columns),"changed_cells":len(cs.changes),"changes":[{"key":x.key,"column":x.column,"before":x.before,"current_bad":x.after} for x in cs.changes]})
        print("\nRECOVERY PREVIEW")
        for p in previews: print(p)
        if dry_run:
            return self._finish(run_id,scope_type,targets,candidates,confirmed,abstained,"PREVIEW",{"preview":previews})
        if abstained or not plans:
            return self._finish(run_id,scope_type,targets,candidates,confirmed,abstained,"ABSTAIN",{"preview":previews,"reason":"No safely executable plan"})
        if not approve_recovery():
            return self._finish(run_id,scope_type,targets,candidates,confirmed,abstained,"NOT_APPLIED",{"preview":previews})
        recovered=[]; failures=[]
        for plan in plans:
            execute_cell_restore(self.spark,plan); bad=validate_restored(self.spark,plan)
            if bad: failures.extend([(plan.target.identifier,*x) for x in bad])
            else: recovered.append(plan.target.identifier)
        status="PASS" if not failures else "FAIL"
        return self._finish(run_id,scope_type,targets,candidates,confirmed,abstained,status,{"preview":previews,"validation_failures":failures},recovered)

    def causal_preview(
        self,
        *,
        database,
        starting_table,
        estimated_fault_time,
        tables,
        registered_rule_ids=(),
        root_event_id=None,
    ):
        """
        Build a read-only causal recovery preview.

        This method performs discovery and causal classification only.
        It does NOT mutate Delta tables.
        """
        candidates = find_fault_candidates(
            self.spark,
            database,
            starting_table,
            estimated_fault_time,
            window_minutes=self.window,
        )

        if not candidates:
            print("\nCAUSAL PREVIEW RESULT: ABSTAIN")
            print("Reason: No fault candidate with structured lineage metadata was found.")
            return None

        print("\nCAUSAL ROOT CANDIDATES")
        for i, c in enumerate(candidates, 1):
            print(
                f"[{i}] {c.table_name} V{c.version} "
                f"event={c.event_id} actor={c.actor} "
                f"time={c.timestamp} distance={c.distance_seconds:.1f}s"
            )

        root = None

        if root_event_id:
            matches = [c for c in candidates if c.event_id == root_event_id]

            if len(matches) != 1:
                print("\nCAUSAL PREVIEW RESULT: ABSTAIN")
                print(
                    f"Reason: expected exactly one candidate for "
                    f"root_event_id={root_event_id!r}; found {len(matches)}."
                )
                return None

            root = matches[0]

        else:
            raw = input(
                "Enter confirmed faulty candidate number, "
                "or press Enter to ABSTAIN: "
            ).strip()

            if not raw:
                print("\nCAUSAL PREVIEW RESULT: ABSTAIN")
                print("Reason: No root event confirmed.")
                return None

            try:
                idx = int(raw) - 1
            except ValueError:
                print("\nCAUSAL PREVIEW RESULT: ABSTAIN")
                print("Reason: Candidate selection was not a valid integer.")
                return None

            if idx < 0 or idx >= len(candidates):
                print("\nCAUSAL PREVIEW RESULT: ABSTAIN")
                print("Reason: Candidate selection was outside the valid range.")
                return None

            root = candidates[idx]

        try:
            scope, actions, abstain = build_causal_preview(
                self.spark,
                database,
                root,
                tables,
                registered_rule_ids=registered_rule_ids,
            )
        except ValueError as exc:
            print("\nCAUSAL PREVIEW RESULT: ABSTAIN")
            print(str(exc))
            return None

        print_causal_preview(root, scope, actions, abstain)

        return {
            "root": root,
            "scope": scope,
            "actions": actions,
            "abstain": abstain,
            "execution_ready": not bool(abstain),
        }


    def causal_recover(
        self, *, database, starting_table, estimated_fault_time, tables, registry,
        root_event_id=None, root_key_columns=None, dry_run=False, require_approval=True, deployment_profile=None,
    ):
        """Plan and, when approved, execute causal selective recovery.

        The confirmed root is restored from Delta CDF; causal descendants are
        recomputed only through trusted RuleRegistry callables. This method
        fails closed when CDF/change/conflict/rule evidence is insufficient.
        """
        from uuid import uuid4
        run_id = str(uuid4())
        tables = tuple(tables)
        profile = deployment_profile or DeploymentProfile()
        try:
            if len(set(tables)) != len(tables) or starting_table not in tables:
                raise ValueError("ABSTAIN: Invalid or incomplete declared table scope")
            capabilities = runtime_capabilities(self.spark, profile)
            profile.authorize()
            fence = VersionFence(
                lambda: snapshot_versions(self.spark, database, tables),
                snapshot_versions(self.spark, database, tables),
            )
        except Exception as exc:
            payload = {"status": "ABSTAIN", "run_id": run_id, "error": str(exc)}
            payload["report_path"] = write_causal_report(run_id, payload)
            return payload
        preview = self.causal_preview(
            database=database, starting_table=starting_table,
            estimated_fault_time=estimated_fault_time, tables=tables,
            registered_rule_ids=registry.ids(), root_event_id=root_event_id,
        )
        if preview is None:
            return {"status": "ABSTAIN", "run_id": run_id, "reason": "Causal preview unavailable"}

        root = preview["root"]
        actions = preview["actions"]
        execution_plan = build_execution_plan(actions, registry)
        keys = tuple(root_key_columns or self.default_keys)
        target = DeltaTarget(f"{database}.{root.table_name}", "table", keys)
        reasons = list(execution_plan.abstain_reasons)

        for action in execution_plan.actions:
            if action.decision == "RECOMPUTE":
                try:
                    validator = registry.get_validator(
                        action.rule_id
                    )

                    if not callable(validator):
                        raise ValueError("Invalid validator")
                    from src.recovery.rule_registry import RuleRegistry
                    if isinstance(registry, RuleRegistry):
                        registry.validate_scope(action)

                except Exception as exc:
                    reasons.append(
                        f"Missing or invalid validator for "
                        f"{action.rule_id}: {exc}"
                    )

        root_plan = None

        if not cdf_enabled(self.spark, target):
            reasons.append(f"CDF is not enabled for confirmed root table {target.identifier}")
        else:
            try:
                cs = discover_update_changes(self.spark, target, root.version, list(keys), self.max_changed_rows)
                if cs.unsupported_types or not cs.changes:
                    reasons.append(f"Unsupported/no UPDATE CDF pairs: {sorted(cs.unsupported_types)}")
                else:
                    conflicts = find_same_cell_conflicts(self.spark, cs)
                    if conflicts:
                        reasons.append(f"Later same-cell conflict on {len(conflicts)} cells")
                    else:
                        root_plan = RecoveryPlan(target, root.version, keys, cs.changes)
            except Exception as exc:
                reasons.append(str(exc))

        try:
            fence.verify()
        except Exception as exc:
            reasons.append(str(exc))

        action_payload = [{
            "event_id": a.event_id, "table_name": a.table_name, "decision": a.decision,
            "rule_id": a.rule_id, "executable": a.executable, "reason": a.reason,
            "read_set": list(a.read_set), "write_set": list(a.write_set),
        } for a in actions]
        payload = {
            "run_id": run_id, "database": database, "root_event_id": root.event_id,
            "root_table": root.table_name, "root_version": root.version, "dry_run": dry_run,
            "actions": action_payload, "execution_ready": not reasons and root_plan is not None,
            "approved": False, "abstain_reasons": reasons,
            "deployment_capabilities": capabilities,
            "initial_versions": {k: v[0] for k, v in fence.expected.items()},
        }

        if reasons or root_plan is None:
            payload["status"] = "ABSTAIN"
            payload["error"] = "; ".join(reasons)
            payload["report_path"] = write_causal_report(run_id, payload)
            print(f"\nFINAL RESULT: ABSTAIN\nEvidence report: {payload['report_path']}")
            return payload

        print("\nEXECUTION-READY ROOT RESTORATION")
        print(f"  Root table/version : {target.identifier} / V{root.version}")
        print(f"  Key columns        : {list(keys)}")
        print(f"  Changed records    : {len(cs.changed_keys)}")
        print(f"  Changed cells      : {len(cs.changes)}")

        if dry_run:
            payload["status"] = "PREVIEW"
            payload["report_path"] = write_causal_report(run_id, payload)
            print(f"\nFINAL RESULT: PREVIEW\nEvidence report: {payload['report_path']}")
            return payload

        approved = True
        if require_approval:
            approved = approve_recovery()
        payload["approved"] = approved
        if not approved:
            payload["status"] = "NOT_APPLIED"
            payload["report_path"] = write_causal_report(run_id, payload)
            print(f"\nFINAL RESULT: NOT_APPLIED\nEvidence report: {payload['report_path']}")
            return payload

        result = execute_causal_plan(self.spark, execution_plan, root_plan, registry, run_id, fence=fence)
        payload.update({
            "status": result.status, "executed_events": result.executed_events,
            "preserved_events": result.preserved_events,
            "validation_failures": result.validation_failures, "error": result.error,
            "timings_seconds": result.timings_seconds,
        })
        payload["report_path"] = write_causal_report(run_id, payload)
        print(f"\nFINAL RESULT: {result.status}\nEvidence report: {payload['report_path']}")
        return payload

    def _finish(self,run_id,scope_type,targets,candidates,confirmed,abstained,status,details,recovered=None):
        payload={"run_id":run_id,"status":status,"scope_type":scope_type,"tables_discovered":[t.identifier for t in targets],"candidate_events":[{"table":c.target.identifier,"version":c.version,"timestamp":c.timestamp,"operation":c.operation,"distance_seconds":c.distance_seconds} for c in candidates],"confirmed_roots":[{"table":c.target.identifier,"version":c.version} for c in confirmed],"abstained_tables":abstained,"recovered_tables":recovered or [],"details":details}
        report=write_report(run_id,payload)
        print(f"\nFINAL RESULT: {status}\nEvidence report: {report}")
        return RecoveryResult(status,run_id,scope_type,len(targets),len(candidates),len(confirmed),recovered or [],abstained,report,details)
