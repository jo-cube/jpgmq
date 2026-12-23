# Consumer protocol

Membership changes lock the group, then the members of this subscription
in UUID order, then changed assignments in partition order. All reads after
the group lock use fresh READ COMMITTED snapshots. A first join inserts
all starts atomically with membership. A delayed join gets a fresh UUID
and can leave an unrenewed lease. It cannot reinitialize existing starts.
A leave removes just that incarnation and recomputes the distribution.
Heartbeat locks just the member and checks expiry **after** waiting.
It cannot insert a missing member or shorten a newer renewal.

Sticky assignment retains existing owners up to their balanced shares.
An assignment held by an acknowledgement is skipped. A retry flag on
the remaining members requests a fresh pass. Without live members the
next join does it. There is deliberately no cascading foreign key to a
member. Every owner change increments the generation, including release
to nobody. A lease controls permission to read. Acknowledgement rights
end when ownership changes.
