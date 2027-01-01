def confirm_candidate(candidate):
    print(f"\nCandidate: {candidate.target.identifier} V{candidate.version} {candidate.operation} @ {candidate.timestamp}")
    return input("Confirm this as the faulty root event? [y/N]: ").strip().lower() in {"y","yes"}

def approve_recovery():
    return input("\nApprove selective recovery? [y/N]: ").strip().lower() in {"y","yes"}
