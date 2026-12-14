// A deliberately single-slot, fail-closed activity processor for the existing
// experimental gRPC protocol. No workflow interpreter or database credentials.
package main

import (
 "bytes"
 "context"
 "crypto/rand"
 "crypto/tls"
 "crypto/x509"
 "encoding/json"
 "fmt"
 "io"
 "log"
 "net/http"
 "os"
 "os/signal"
 "strings"
 "syscall"
 "time"

 "google.golang.org/grpc"
 "google.golang.org/grpc/credentials"
 "google.golang.org/grpc/metadata"
 "workflowcore.example/go-worker/wire"
 "workflowcore.example/go-worker/wirev2"
)

const namespace = "go-experiment"
const activity = "double"

type identity struct {
 SessionID string `json:"sessionId"`
 InstanceID string `json:"instanceId"`
 OwnerID string `json:"ownerId"`
}
type route struct {
 HubID string `json:"hubId"`
 Partition int `json:"partition"`
 OwnerEpoch int64 `json:"ownerEpoch"`
 LeaseUntil time.Time `json:"leaseUntil"`
 Session identity `json:"session"`
}
type grant struct {
 Sequence int64 `json:"sequence"`
 HubID string `json:"hubId"`
 Partition int `json:"partition"`
 OwnerEpoch int64 `json:"ownerEpoch"`
 Kind int `json:"kind"`
 Credits int `json:"credits"`
}
type recovery struct {
 Session identity `json:"session"`
 Grant grant `json:"grant"`
}
func (r recovery) owner() string {
 return fmt.Sprintf("push:%s:%d", strings.ReplaceAll(r.Session.SessionID,"-",""),r.Grant.Sequence)
}
type task struct {
 ID string `json:"id"`
 HubID string `json:"hubId"`
 PartitionID int `json:"partitionId"`
 TaskType string `json:"taskType"`
 WorkflowID string `json:"workflowId"`
 Version int `json:"version"`
 Epoch int64 `json:"epoch"`
 LeaseUntil time.Time `json:"leaseUntil"`
 Payload json.RawMessage `json:"payload"`
}
type assignment struct {
 SessionID string `json:"sessionId"`
 Grant grant `json:"grant"`
 Tasks []task `json:"tasks"`
 Uncertain bool `json:"uncertain"`
}
type input struct { Value int64 `json:"value"` }
type output struct {
 Value int64 `json:"value"`
 Runtime string `json:"runtime"`
}
func handle(raw json.RawMessage) (output,error) {
 var in input
 if err:=json.Unmarshal(raw,&in);err!=nil{return output{},err}
 if in.Value > 1<<60 || in.Value < -(1<<60) {return output{},fmt.Errorf("input out of range")}
 return output{2*in.Value,"go"},nil
}
func uuid() string {
 var b [16]byte
 if _,err:=rand.Read(b[:]);err!=nil{panic(err)}
 b[6]=(b[6]&15)|64; b[8]=(b[8]&63)|128
 return fmt.Sprintf("%x-%x-%x-%x-%x",b[:4],b[4:6],b[6:8],b[8:10],b[10:])
}
func pack(kind string,value any) *wire.Frame {
 b,err:=json.Marshal(value);if err!=nil{panic(err)}
 return &wire.Frame{Kind:kind,Payload:b}
}
func env(name string) string {
 v:=os.Getenv(name);if v==""{log.Fatalf("missing %s",name)};return v
}
type worker struct{
 base,token string
 http *http.Client
}
func(w worker) post(ctx context.Context,path string,payload any)(int,error){
 res,err:=w.postResponse(ctx,path,payload)
 if err!=nil{return 0,err}
 defer res.Body.Close()
 _,err=io.Copy(io.Discard,io.LimitReader(res.Body,65536))
 return res.StatusCode,err
}
func(w worker) postResponse(ctx context.Context,path string,payload any)(*http.Response,error){
 body,err:=json.Marshal(payload);if err!=nil{return nil,err}
 req,err:=http.NewRequestWithContext(ctx,"POST",w.base+path,bytes.NewReader(body));if err!=nil{return nil,err}
 req.Header.Set("Authorization","Bearer "+w.token)
 req.Header.Set("Content-Type","application/json")
 return w.http.Do(req)
}
func run(ctx context.Context, progress *recoveryState) error {
 address:=env("WFC_GO_ADDRESS")
 token:=env("WFC_GO_TOKEN")
 ca,err:=os.ReadFile(env("WFC_GO_CA"));if err!=nil{return err}
 roots:=x509.NewCertPool();if !roots.AppendCertsFromPEM(ca){return fmt.Errorf("invalid CA")}
 cert,err:=tls.LoadX509KeyPair(env("WFC_GO_CERT"),env("WFC_GO_KEY"));if err!=nil{return err}
 cfg:=&tls.Config{RootCAs:roots,Certificates:[]tls.Certificate{cert},MinVersion:tls.VersionTLS12}
 w:=worker{"https://"+address,token,&http.Client{Transport:&http.Transport{TLSClientConfig:cfg.Clone()},Timeout:5*time.Second,CheckRedirect:func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}}}
 defer w.http.CloseIdleConnections()
 if progress.pending != nil {
  if err := w.awaitRetirement(ctx, *progress.pending); err != nil { return err }
  log.Printf("retired previous grant %d", progress.pending.Grant.Sequence)
  progress.pending = nil
 }
 if err := w.register(ctx, "/api/hub/activity-registrations",
  map[string]any{"hubId": namespace, "activityType": activity, "version": 1, "partitions": 4}); err != nil {
  return err
 }
 capabilities := []any{map[string]any{"hubId":namespace,"taskType":activity,"version":1}}
 runPortable := os.Getenv("WFC_GO_PORTABLE_WORKFLOW") == "true"
 mixed := runPortable || os.Getenv("WFC_GO_MIXED_WORKFLOW") == "true"
 if mixed {
  if err := w.register(ctx, "/api/hub/activity-registrations", mixedRegistration); err != nil {
   return err
  }
  capabilities = append(capabilities, map[string]any{"hubId":namespace,"taskType":mixedActivity,"version":1})
 }
 laneCapabilities := []any{map[string]any{"hubId": namespace, "kind": 0, "tasks": capabilities}}
 lanes, workflowSlots := 1, 0
 if runPortable {
  if err := portableExample.Validate(); err != nil { return err }
  if err := w.register(ctx, "/api/hub/definitions", portableRegistration()); err != nil {
   return err
  }
  laneCapabilities = append(laneCapabilities, map[string]any{
   "hubId": namespace, "kind": 1,
   "tasks": []any{map[string]any{"hubId": namespace, "taskType": nativeWorkflow, "version": 1}},
   "workflows": []any{map[string]any{"hubId": namespace, "definitionId": portableExample.ID, "version": portableExample.Version}},
  })
  lanes, workflowSlots = 2, 1
 }
 conn,err:=grpc.NewClient(address,grpc.WithTransportCredentials(credentials.NewTLS(cfg)),grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(8<<20),grpc.MaxCallSendMsgSize(8<<20)))
 if err!=nil{return err};defer conn.Close()
 ctx,cancel:=context.WithCancel(metadata.AppendToOutgoingContext(ctx,"authorization","Bearer "+token));defer cancel()
 stub:=wire.NewWorkerTransportClient(conn)
 var control controlLane
 if runPortable {
  stream, err := wirev2.NewWorkerTransportClient(conn).Control(ctx)
  if err != nil { return err }
  control = typedControl{stream: stream}
 } else {
  stream, err := stub.Control(ctx)
  if err != nil { return err }
  control = stream
 }
 registration:=map[string]any{"processorId":uuid(),"partitionCount":4,"activitySlots":1,"workflowSlots":workflowSlots,"capabilities":laneCapabilities}
 if err=control.Send(pack("register-distributed",registration));err!=nil{return err}
 ready,err:=control.Recv();if err!=nil{return err}
 var session identity
 if ready.Kind!="ready"||json.Unmarshal(ready.Payload,&session)!=nil||session.SessionID==""{return fmt.Errorf("invalid control handshake")}
 var execution executionLane
 if runPortable {
  stream, err := wirev2.NewWorkerTransportClient(conn).Execution(ctx)
  if err != nil { return err }
  execution = typedExecution{stream: stream}
 } else {
  stream, err := stub.Execution(ctx)
  if err != nil { return err }
  execution = stream
 }
 if err=execution.Send(pack("attach",session));err!=nil{return err}
 ready,err=execution.Recv();if err!=nil{return err}
 var attached identity
 if ready.Kind!="ready"||json.Unmarshal(ready.Payload,&attached)!=nil||attached!=session{return fmt.Errorf("invalid execution handshake")}
 log.Print("Go worker attached")
 // A single control reader avoids concurrent Recv. The main loop exclusively
 // owns credits. Uncertain delivery closes the session for reconciliation.
 frames:=make(chan *wire.Frame,8)
 errs:=make(chan error,1)
 go func(){for{f,e:=control.Recv();if e!=nil{errs<-e;return};select{case frames<-f:case <-ctx.Done():return}}}()
 ticker:=time.NewTicker(150*time.Millisecond);defer ticker.Stop()
 var routes []route
 var pending *recovery
 var seq int64
 next:=0
 for {
  select {
  case <-ctx.Done():return ctx.Err()
  case e:=<-errs:return e
  case <-ticker.C:
   if pending!=nil||len(routes)==0{continue}
   kind := next % lanes
   r:=routes[(next/lanes)%len(routes)];next++
   if r.HubID!=namespace||!r.LeaseUntil.After(time.Now()){continue}
   seq++
   offer:=recovery{r.Session,grant{seq,r.HubID,r.Partition,r.OwnerEpoch,kind,1}}
   pending=&offer
   progress.pending = pending
   if err:=control.Send(pack("distributed-grants",[]recovery{offer}));err!=nil{return err}
  case f:=<-frames:
   switch f.Kind{
   case "pulse":
   case "topology":
    if err:=json.Unmarshal(f.Payload,&routes);err!=nil{return err}
   case "assignment":
    var a assignment
    if err:=json.Unmarshal(f.Payload,&a);err!=nil{return err}
    if pending==nil||a.SessionID!=pending.Session.SessionID||a.Grant!=pending.Grant||len(a.Tasks)>1{return fmt.Errorf("unexpected assignment identity")}
    if a.Uncertain { return fmt.Errorf("%w: uncertain grant %d", errReconnect, pending.Grant.Sequence) }
    if len(a.Tasks)==1{
     t:=a.Tasks[0]
     if t.HubID!=namespace||t.PartitionID!=pending.Grant.Partition||t.Version!=1||t.Epoch<1||!t.LeaseUntil.After(time.Now()){return fmt.Errorf("invalid task assignment")}
     t.LeaseUntil, err = w.renewBeforeWork(ctx, t, pending.owner(), execution, runPortable)
     if err != nil { return err }
     kind, resource, fallback := "complete", t.ID, "/api/hub/tasks/" + t.ID + "/complete"
     var frozen map[string]any
     if pending.Grant.Kind == 1 {
      if !runPortable || t.TaskType != nativeWorkflow || t.WorkflowID == "" {
       return fmt.Errorf("unexpected workflow task %q", t.TaskType)
      }
      kind, resource, fallback = "commit", t.WorkflowID, "/api/hub/workflows/" + t.WorkflowID + "/native-commits"
      frozen, err = portableCommit(execution, t, pending.owner())
     } else {
      var out any
      switch {
      case t.TaskType == activity && t.WorkflowID == "":
       out, err = handle(t.Payload)
      case mixed && t.TaskType == mixedActivity:
       out, err = handleMixed(t)
      default:
       return fmt.Errorf("unexpected activity identity %q", t.TaskType)
      }
      frozen = map[string]any{"workerId": pending.owner(), "epoch": t.Epoch, "result": out}
     }
     if err != nil { return err }
     request:=pack(kind,frozen);request.Correlation=uuid();request.ResourceId=resource
     err=execution.Send(request)
     if err==nil {
      var reply *wire.Frame
      reply,err=execution.Recv()
      if err==nil && (reply.Kind!="reply"||reply.Correlation!=request.Correlation){return fmt.Errorf("invalid completion ACK")}
      if err==nil && reply.Status>=200&&reply.Status<300{
       if t.TaskType == mixedActivity && os.Getenv("WFC_GO_REPLAY_COMPLETION") == "true" {
        if err := replayCompletion(execution, request); err != nil { return err }
        log.Printf("replayed completion for %s", t.ID)
       }
       if kind == "commit" {
        if os.Getenv("WFC_GO_REPLAY_COMPLETION") == "true" {
         code, replayErr := w.post(ctx, fallback, frozen)
         if replayErr != nil || code < 200 || code >= 300 {
          return fmt.Errorf("workflow commit replay rejected: %d %v", code, replayErr)
         }
         log.Printf("replayed workflow commit for %s", t.WorkflowID)
        }
        log.Printf("committed workflow %s epoch=%d over gRPC", t.WorkflowID, t.Epoch)
       } else {
        log.Printf("completed %s epoch=%d over gRPC",t.ID,t.Epoch)
       }
       pending=nil
       progress.pending = nil
       continue
      }
      if err == nil && reply.Status == http.StatusConflict {
       return fmt.Errorf("%w: completion lease is stale", errReconnect)
      }
      if err == nil && !transientHTTP(int(reply.Status)) { return fmt.Errorf("completion rejected: %d", reply.Status) }
     }
     // Retry only the frozen result; never execute the body again in this lease.
     // Reconnect both streams after REST recovery.
     for t.LeaseUntil.After(time.Now()){
      code,err:=w.post(ctx,fallback,frozen)
      if err==nil&&code>=200&&code<300 {
       progress.pending = nil
       return fmt.Errorf("%w: frozen result recovered over REST", errReconnect)
      }
      if err == nil && code == http.StatusConflict {
       return fmt.Errorf("%w: completion lease is stale", errReconnect)
      }
      if err == nil && !transientHTTP(code) { return fmt.Errorf("REST completion rejected: %d", code) }
      select{case <-ctx.Done():return ctx.Err();case <-time.After(250*time.Millisecond):}
     }
     return fmt.Errorf("%w: completion remained uncertain until lease deadline", errReconnect)
    }
    pending=nil
    progress.pending = nil
   default:return fmt.Errorf("unexpected control frame %q",f.Kind)
   }
  }
 }
}
func main(){
 ctx,stop:=signal.NotifyContext(context.Background(),os.Interrupt,syscall.SIGTERM);defer stop()
 if err:=supervise(ctx, run);err!=nil&&ctx.Err()==nil{log.Fatal(err)}
}
