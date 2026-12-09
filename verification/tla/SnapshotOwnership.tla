------------------------ MODULE SnapshotOwnership --------------------------
EXTENDS Integers, FiniteSets
CONSTANT ProtectStaging, WaitForComplete
VARIABLES banks, active, raft, payloads, artifact, artifactReady, installing,
          target, remaining, verified, descriptor, published
vars == <<banks,active,raft,payloads,artifact,artifactReady,installing,
          target,remaining,verified,descriptor,published>>
Banks == {"a","b"}
Payloads == {"p","q"}
Other(b) == CHOOSE x \in Banks \ {b} : TRUE
Init ==
    /\ banks = [b \in Banks |-> IF b = "a" THEN Payloads ELSE {}]
    /\ active = "a" /\ raft = Payloads /\ payloads = Payloads
    /\ artifact = {} /\ artifactReady = FALSE
    /\ installing = FALSE /\ target = "b" /\ remaining = {}
    /\ verified = FALSE /\ descriptor = "initial" /\ published = Payloads

\* An artifact has independent payload copies, not references into CF_PAYLOAD.
BuildArtifact ==
    /\ ~artifactReady
    /\ artifact' = banks[active] /\ artifactReady' = TRUE
    /\ UNCHANGED <<banks,active,raft,payloads,installing,target,remaining,
                  verified,descriptor,published>>
BeginInstall ==
    /\ artifactReady /\ ~installing /\ descriptor = "initial"
    /\ installing' = TRUE /\ target' = Other(active)
    /\ banks' = [banks EXCEPT ![Other(active)] = {}]
    /\ remaining' = artifact /\ verified' = FALSE
    /\ UNCHANGED <<active,raft,payloads,artifact,artifactReady,descriptor,published>>
InstallBatch ==
    /\ installing /\ remaining # {}
    /\ \E p \in remaining :
         /\ payloads' = payloads \cup {p}
         /\ banks' = [banks EXCEPT ![target] = @ \cup {p}]
         /\ remaining' = remaining \ {p}
    /\ UNCHANGED <<active,raft,artifact,artifactReady,installing,target,verified,
                  descriptor,published>>
Verify ==
    /\ installing /\ remaining = {} /\ banks[target] = artifact
    /\ verified' = TRUE
    /\ UNCHANGED <<banks,active,raft,payloads,artifact,artifactReady,installing,
                  target,remaining,descriptor,published>>
\* Active bank and snapshot descriptor share one synchronous metadata batch.
Publish ==
    /\ installing /\ (~WaitForComplete \/ verified)
    /\ active' = target /\ descriptor' = "snapshot" /\ published' = banks[target]
    /\ installing' = FALSE /\ verified' = FALSE
    /\ UNCHANGED <<banks,raft,payloads,artifact,artifactReady,target,remaining>>
Retain ==
    /\ ~installing
    /\ \E p \in banks[active] :
         banks' = [banks EXCEPT ![active] = @ \ {p}]
    /\ UNCHANGED <<active,raft,payloads,artifact,artifactReady,installing,target,
                  remaining,verified,descriptor,published>>
Purge ==
    /\ artifactReady
    /\ \E p \in raft : raft' = raft \ {p}
    /\ UNCHANGED <<banks,active,payloads,artifact,artifactReady,installing,
                  target,remaining,verified,descriptor,published>>
Collect ==
    LET roots == raft \cup banks[active] \cup
            (IF ProtectStaging THEN banks[Other(active)] ELSE {})
    IN /\ \E p \in payloads \ roots : payloads' = payloads \ {p}
       /\ UNCHANGED <<banks,active,raft,artifact,artifactReady,installing,
                      target,remaining,verified,descriptor,published>>
Cleanup ==
    /\ ~installing
    /\ banks' = [banks EXCEPT ![Other(active)] = {}]
    /\ UNCHANGED <<active,raft,payloads,artifact,artifactReady,installing,
                  target,remaining,verified,descriptor,published>>
\* Crash forgets transfer/verification state, but never half a published batch.
Crash ==
    /\ installing' = FALSE /\ verified' = FALSE /\ remaining' = {}
    /\ UNCHANGED <<banks,active,raft,payloads,artifact,artifactReady,
                  target,descriptor,published>>
Next == BuildArtifact \/ BeginInstall \/ InstallBatch \/ Verify \/ Publish
        \/ Retain \/ Purge \/ Collect \/ Cleanup \/ Crash
Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ banks \in [Banks -> SUBSET Payloads] /\ active \in Banks /\ target \in Banks
    /\ raft \subseteq Payloads /\ payloads \subseteq Payloads
    /\ artifact \subseteq Payloads /\ remaining \subseteq artifact
    /\ descriptor \in {"initial","snapshot"}
ReferencedPayloadsExist ==
    raft \cup banks["a"] \cup banks["b"] \subseteq payloads
PublicationComplete ==
    descriptor = "snapshot" => artifactReady /\ published = artifact
InstallComplete ==
    verified => remaining = {} /\ banks[target] = artifact
ReadableSnapshot ==
    descriptor = "snapshot" => banks[active] \subseteq published
=============================================================================
