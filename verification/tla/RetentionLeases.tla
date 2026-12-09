-------------------------- MODULE RetentionLeases --------------------------
EXTENDS Integers, FiniteSets, TLC

CONSTANTS RecordCount, LeaseIds, Leaders, ClockError, LeaseDuration,
          HardLifetime, LastAdmission, MaxTime, ProtectLeases, RewindReleased

ASSUME /\ RecordCount > 0
       /\ LeaseIds # {}
       /\ Leaders # {}
       /\ ClockError >= 0
       /\ LeaseDuration > 0
       /\ HardLifetime >= LeaseDuration
       /\ LastAdmission >= 0
       /\ MaxTime >= LastAdmission + 2 * ClockError + HardLifetime
       /\ ProtectLeases \in BOOLEAN
       /\ RewindReleased \in BOOLEAN

VARIABLES now, lower, upper, floor, cursor, retained, leases, leader

vars == <<now, lower, upper, floor, cursor, retained, leases, leader>>
Records == 0..(RecordCount - 1)
Min(s) == CHOOSE x \in s : \A y \in s : x <= y
Max(s) == CHOOSE x \in s : \A y \in s : x >= y
Range(lease) == lease.first..(lease.last - 1)

\* Observations from different leaders may move backwards; persisted bounds do not.
Observations ==
    {[lo |-> l, hi |-> h] :
        l \in Max({0, now - ClockError})..now,
        h \in now..(now + ClockError)}
Lower(c) == Max({lower, c.lo})
Upper(c) == Max({upper, c.hi})
Active(lease, clockLower) ==
    /\ lease.status = "active"
    /\ clockLower < lease.expires
    /\ clockLower < lease.hard
Expiring(c) ==
    {i \in LeaseIds :
        leases[i].status = "active" /\ ~Active(leases[i], Lower(c))}
ExpiredLeases(c) ==
    [i \in LeaseIds |->
        IF i \in Expiring(c)
        THEN [leases[i] EXCEPT !.status = "expired"]
        ELSE leases[i]]
Rewound(c) ==
    IF RewindReleased
    THEN Min({cursor} \cup {leases[i].first : i \in Expiring(c)})
    ELSE cursor
Protected(offset, c) ==
    \E i \in LeaseIds :
        Active(leases[i], Lower(c)) /\ offset \in Range(leases[i])

Init ==
    /\ now = 0
    /\ lower = 0
    /\ upper = 0
    /\ floor = 0
    /\ cursor = 0
    /\ retained = Records
    /\ leases = [i \in LeaseIds |->
        [status |-> "unused", first |-> 0, last |-> 0,
         expires |-> 0, hard |-> 0]]
    /\ leader \in Leaders

Tick ==
    /\ now < MaxTime
    /\ now' = now + 1
    /\ UNCHANGED <<lower, upper, floor, cursor, retained, leases, leader>>

\* Only the current leader proposes commands. A handoff preserves committed state.
ChangeLeader ==
    /\ leader' \in Leaders \ {leader}
    /\ UNCHANGED <<now, lower, upper, floor, cursor, retained, leases>>

AdvanceFloor ==
    \E target \in floor..RecordCount, c \in Observations :
        /\ floor' = target
        /\ lower' = Lower(c)
        /\ upper' = Upper(c)
        /\ UNCHANGED <<now, cursor, retained, leases, leader>>

Admit ==
    \E i \in LeaseIds, first \in floor..(RecordCount - 1), c \in Observations :
      \E last \in (first + 1)..RecordCount :
        /\ now <= LastAdmission
        /\ leases[i].status = "unused"
        /\ leases' = [ExpiredLeases(c) EXCEPT
            ![i] = [status |-> "active", first |-> first, last |-> last,
                    expires |-> Upper(c) + LeaseDuration,
                    hard |-> Upper(c) + HardLifetime]]
        /\ cursor' = Rewound(c)
        /\ lower' = Lower(c)
        /\ upper' = Upper(c)
        /\ UNCHANGED <<now, floor, retained, leader>>

Renew ==
    \E i \in LeaseIds, c \in Observations :
        LET deadline == Upper(c) + LeaseDuration IN
        /\ Active(leases[i], Lower(c))
        /\ deadline > leases[i].expires
        /\ deadline <= leases[i].hard
        /\ leases' = [ExpiredLeases(c) EXCEPT ![i].expires = deadline]
        /\ cursor' = Rewound(c)
        /\ lower' = Lower(c)
        /\ upper' = Upper(c)
        /\ UNCHANGED <<now, floor, retained, leader>>

Release ==
    \E i \in LeaseIds, c \in Observations :
        /\ Active(leases[i], Lower(c))
        /\ leases' = [ExpiredLeases(c) EXCEPT ![i].status = "released"]
        /\ cursor' = IF RewindReleased
                     THEN Min({Rewound(c), leases[i].first})
                     ELSE cursor
        /\ lower' = Lower(c)
        /\ upper' = Upper(c)
        /\ UNCHANGED <<now, floor, retained, leader>>

\* One examined offset per command abstracts the bounded maintenance loop.
Maintain ==
    \E c \in Observations :
        LET pos == Rewound(c)
            reclaim == pos < floor /\ (~ProtectLeases \/ ~Protected(pos, c))
        IN
        /\ retained' = IF reclaim THEN retained \ {pos} ELSE retained
        /\ cursor' = IF pos < floor THEN pos + 1 ELSE pos
        /\ leases' = ExpiredLeases(c)
        /\ lower' = Lower(c)
        /\ upper' = Upper(c)
        /\ UNCHANGED <<now, floor, leader>>

Next == Tick \/ ChangeLeader \/ AdvanceFloor \/ Admit \/ Renew \/ Release \/ Maintain
Spec == Init /\ [][Next]_vars /\ WF_vars(Tick) /\ WF_vars(Maintain)

TypeOK ==
    /\ now \in 0..MaxTime
    /\ lower \in 0..MaxTime
    /\ upper \in 0..(MaxTime + ClockError)
    /\ floor \in 0..RecordCount
    /\ cursor \in 0..floor
    /\ retained \subseteq Records
    /\ leader \in Leaders
    /\ leases \in [LeaseIds ->
        [status : {"unused", "active", "expired", "released"},
         first : 0..RecordCount, last : 0..RecordCount,
         expires : 0..(MaxTime + ClockError + HardLifetime),
         hard : 0..(MaxTime + ClockError + HardLifetime)]]

ClockSound == lower <= now /\ upper <= now + ClockError
\* The upper bound is the latest observation, not necessarily current wall time.
ClockOrdered == lower <= upper
UnexpiredRecordsPresent ==
    {r \in Records : r >= floor} \subseteq retained
ActiveLeaseRecordsPresent ==
    \A i \in LeaseIds :
        Active(leases[i], lower) => Range(leases[i]) \subseteq retained
NoEarlyExpiry ==
    \A i \in LeaseIds :
        leases[i].status = "expired" => now >= Min({leases[i].expires, leases[i].hard})
LeaseDeadlinesBounded ==
    \A i \in LeaseIds :
        leases[i].status # "unused" =>
            /\ leases[i].first < leases[i].last
            /\ leases[i].expires <= leases[i].hard
FloorMonotone == [][floor' >= floor]_vars
ClockMonotone == [][lower' >= lower /\ upper' >= upper]_vars
ReclamationProgress ==
    \A r \in Records : (r < floor /\ r \in retained) ~> (r \notin retained)
=============================================================================
