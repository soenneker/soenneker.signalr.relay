namespace Soenneker.SignalR.Relay.Dtos;

/// <summary>Current routing counts. User and group counts are scoped to each hub.</summary>
internal readonly record struct RelayStatistics(long ClientConnections, long AvailableServerTunnels, long ConnectedUsers, long ActiveGroups, long PendingServerInvocations);
