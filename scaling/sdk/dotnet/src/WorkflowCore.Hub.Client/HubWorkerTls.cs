using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace WorkflowCore.Hub.Client;

// No insecure certificate bypass. Optional private CA for the lab / private PKI.
public static class HubWorkerTls
{
    private static readonly string? CaPath=Environment.GetEnvironmentVariable("WFC_HUB_WORKER_CA");
    private static readonly string? CertPath=Environment.GetEnvironmentVariable("WFC_HUB_WORKER_CERT");
    private static X509Certificate2? LoadClient()=>string.IsNullOrEmpty(CertPath)?null:
        X509CertificateLoader.LoadPkcs12FromFile(CertPath,Environment.GetEnvironmentVariable("WFC_HUB_WORKER_CERT_PASSWORD"));
    private static bool Validate(X509Certificate? certificate,SslPolicyErrors errors)
    {
        if(string.IsNullOrEmpty(CaPath))return errors==SslPolicyErrors.None;
        if(certificate is null||(errors&~SslPolicyErrors.RemoteCertificateChainErrors)!=0)return false;
        using var root=X509CertificateLoader.LoadCertificateFromFile(CaPath);
        using var leaf=new X509Certificate2(certificate);
        using var chain=new X509Chain();
        chain.ChainPolicy.TrustMode=X509ChainTrustMode.CustomRootTrust;
        chain.ChainPolicy.CustomTrustStore.Add(root);
        chain.ChainPolicy.RevocationMode=X509RevocationMode.NoCheck;
        chain.ChainPolicy.ApplicationPolicy.Add(new Oid("1.3.6.1.5.5.7.3.1"));
        return chain.Build(leaf);
    }
    public static SocketsHttpHandler CreateGrpcHandler()
    {
        var handler=new SocketsHttpHandler{EnableMultipleHttp2Connections=false};
        if(LoadClient() is { } cert)handler.SslOptions.ClientCertificates=new X509CertificateCollection{cert};
        if(!string.IsNullOrEmpty(CaPath))handler.SslOptions.RemoteCertificateValidationCallback=(_,cert,_,errors)=>Validate(cert,errors);
        return handler;
    }
    public static HttpClientHandler CreateRestHandler(bool allowRedirects)
    {
        var handler=new HttpClientHandler{AllowAutoRedirect=allowRedirects&&Environment.GetEnvironmentVariable("WFC_HUB_CONNECTIVITY_MODE")!="distributed"};
        if(LoadClient() is { } cert)handler.ClientCertificates.Add(cert);
        if(!string.IsNullOrEmpty(CaPath))handler.ServerCertificateCustomValidationCallback=(_,cert,_,errors)=>Validate(cert,errors);
        return handler;
    }
}
