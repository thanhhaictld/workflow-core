using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace WorkflowCore.Hub.Gateway;

internal static class HubPeerTls
{
    public static SocketsHttpHandler CreateHandler()
    {
        var cert=X509CertificateLoader.LoadPkcs12FromFile(
            Environment.GetEnvironmentVariable("WFC_HUB_PEER_CERT")??throw new InvalidOperationException("Peer certificate required"),
            Environment.GetEnvironmentVariable("WFC_HUB_PEER_CERT_PASSWORD"));
        var root=X509CertificateLoader.LoadCertificateFromFile(
            Environment.GetEnvironmentVariable("WFC_HUB_PEER_CA")??throw new InvalidOperationException("Peer CA required"));
        var handler=new SocketsHttpHandler{EnableMultipleHttp2Connections=true};
        handler.SslOptions.ClientCertificates=new X509CertificateCollection{cert};
        handler.SslOptions.RemoteCertificateValidationCallback=(_,certificate,_,errors)=>
        {
            if(certificate is null||(errors&~SslPolicyErrors.RemoteCertificateChainErrors)!=0)return false;
            using var leaf=new X509Certificate2(certificate);
            using var chain=new X509Chain();
            chain.ChainPolicy.TrustMode=X509ChainTrustMode.CustomRootTrust;
            chain.ChainPolicy.CustomTrustStore.Add(root);
            chain.ChainPolicy.RevocationMode=X509RevocationMode.NoCheck;
            chain.ChainPolicy.ApplicationPolicy.Add(new Oid("1.3.6.1.5.5.7.3.1"));
            return chain.Build(leaf);
        };
        return handler;
    }
}
