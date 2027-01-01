package clients

import "testing"

func TestFencedOwner(t *testing.T) {
	r := Recovery{Session: Identity{SessionID: "00000000-1234-5678-9abc-000000000000"}, Grant: Grant{Sequence: 17}}
	if r.Owner() != "push:00000000123456789abc000000000000:17" {
		t.Fatal(r.Owner())
	}
}
