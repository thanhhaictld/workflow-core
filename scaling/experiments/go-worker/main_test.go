package main
import ("testing";"encoding/json")
func TestHandler(t *testing.T){
 got,err:=handle(json.RawMessage(`{"value":21}`))
 if err!=nil||got.Value!=42||got.Runtime!="go"{t.Fatalf("%+v %v",got,err)}
 if _,err:=handle(json.RawMessage(`{"value":"bad"}`));err==nil{t.Fatal("invalid input accepted")}
}
func TestFencedOwner(t *testing.T){
 r:=recovery{Session:identity{SessionID:"00000000-1234-5678-9abc-000000000000"},Grant:grant{Sequence:17}}
 if r.owner()!="push:00000000123456789abc000000000000:17"{t.Fatal(r.owner())}
}
