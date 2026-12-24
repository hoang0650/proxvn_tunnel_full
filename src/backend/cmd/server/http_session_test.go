package main

import (
    "net"
    "testing"
    "time"
    httpproxy "proxvn/backend/internal/http"
    "proxvn/backend/internal/tunnel"
)

func sessionServer(token string) *server {
    return &server{clients:make(map[string]*clientSession),httpProxy:httpproxy.NewHTTPProxyServer("","","tunnel.example.test",443),httpRequests:make(map[httpRequestKey]chan *httpproxy.HTTPResponse),rateLimiters:make(map[string]*rateLimiter),throttledLogs:make(map[string]time.Time),httpRegistrationToken:token}
}

func registerPipe(t *testing.T,s *server,msg tunnel.Message)(net.Conn,tunnel.Message,chan struct{}){
    t.Helper();srv,client:=net.Pipe();done:=make(chan struct{});go func(){defer close(done);s.handleConnection(srv)}();_ = client.SetDeadline(time.Now().Add(3*time.Second));if err:=tunnel.NewEncoder(client).Encode(msg);err!=nil { t.Fatalf("send: %v",err) };var resp tunnel.Message;if err:=tunnel.NewDecoder(client).Decode(&resp);err!=nil {t.Fatalf("registration: %v",err)};_ = client.SetDeadline(time.Time{});return client,resp,done
}

func TestHTTPRegistrationsNewLeaseEvenForSameID(t *testing.T){
    // A nil reservation store/port pool is intentional: HTTP must not touch either.
    s:=sessionServer("test-token")
    msg:=tunnel.Message{Type:"register",Protocol:"http",ClientID:"hotel-agent",Key:"old-key",Subdomain:"old-request",RequestedPort:10001,Generation:1,RegistrationToken:"test-token",Target:"127.0.0.1:8787"}
    c1,r1,d1:=registerPipe(t,s,msg);defer c1.Close()
    c2,r2,d2:=registerPipe(t,s,msg);defer c2.Close()
    if r1.Type!="registered"||r2.Type!="registered"||r1.Subdomain==r2.Subdomain||r1.Subdomain==msg.Subdomain||len(r1.Subdomain)!=32||len(r2.Subdomain)!=32||r1.Key==r2.Key||r1.ClientID==r2.ClientID||r1.RemotePort!=0||r2.RemotePort!=0 {t.Fatalf("invalid HTTP leases")}
    if s.getClient(r1.ClientID)==nil||s.getClient(r2.ClientID)==nil{t.Fatal("both active sessions not retained")}
    _=c1.Close();select{case <-d1:case <-time.After(3*time.Second):t.Fatal("first session did not retire")}
    if s.getClient(r1.ClientID)!=nil||s.getClient(r2.ClientID)==nil{t.Fatal("session cleanup was not scoped")}
    _=c2.Close();select{case <-d2:case <-time.After(3*time.Second):t.Fatal("second session did not retire")}
    c3,r3,d3:=registerPipe(t,s,msg);_ = c3.Close();<-d3
    if r3.Subdomain==r1.Subdomain||r3.Subdomain==r2.Subdomain{t.Fatal("retired URL reallocated")}
}

func TestHTTPRegistrationTokenRejectsUnauthorized(t *testing.T){
    s:=sessionServer("secret-test-token");srv,c:=net.Pipe();done:=make(chan struct{});go func(){defer close(done);s.handleConnection(srv)}();defer c.Close();_ = c.SetDeadline(time.Now().Add(3*time.Second))
    if err:=tunnel.NewEncoder(c).Encode(tunnel.Message{Type:"register",Protocol:"http",ClientID:"bad",RegistrationToken:"incorrect"});err!=nil{t.Fatal(err)}
    var resp tunnel.Message;if err:=tunnel.NewDecoder(c).Decode(&resp);err==nil&&resp.Type=="registered"{t.Fatal("unauthorized tunnel registered")}
    <-done;s.clientsMu.RLock();defer s.clientsMu.RUnlock();if len(s.clients)!=0{t.Fatal("unauthorized route retained")}
}

func TestHTTPResponsesBelongToTheirControlSession(t *testing.T){
    s:=sessionServer("");one,two:=&clientSession{},&clientSession{};ch:=make(chan *httpproxy.HTTPResponse,1)
    s.httpRequests[httpRequestKey{session:one,id:"request-id"}]=ch
    s.handleHTTPResponse(two,tunnel.Message{ID:"request-id",StatusCode:200,Body:[]byte("foreign")})
    select{case <-ch:t.Fatal("other session injected response");default:}
    s.handleHTTPResponse(one,tunnel.Message{ID:"request-id",StatusCode:200,Body:[]byte("correct")})
    select{case resp:=<-ch:if string(resp.Body)!="correct"{t.Fatal("wrong response")};default:t.Fatal("right session response dropped")}
}
