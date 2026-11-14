namespace Mule.ControlPlane.Transport.Grpc;

using global::Grpc.Net.Client;

public sealed class GrpcControlPlaneOptions
{
    public Uri Address { get; set; }
    public GrpcChannelOptions ChannelOptions { get; set; }
    public Func<Uri, GrpcChannelOptions, GrpcChannel> ChannelFactory { get; set; }
}
