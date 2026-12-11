using System;
using System.Collections.Concurrent;
using System.Net.WebSockets;
using System.Text;

namespace WebSocketExample.Services;

public class ChatConnectionService
{
    private readonly ConcurrentDictionary<string, WebSocket> _sockets = new();
    public string AddSocket(WebSocket socket)
    {
        string connectionId = Guid.NewGuid().ToString();
        _sockets.TryAdd(connectionId, socket);
        return connectionId;
    }

    public async Task RemoveWebSokcet(string connectionId)
    {
        if(_sockets.TryRemove(connectionId, out var socket))
        {
            if(socket.State == WebSocketState.Open)
            {
                await socket.CloseAsync(
                    closeStatus:WebSocketCloseStatus.NormalClosure,
                    statusDescription:"Connection closed by server",
                    cancellationToken: CancellationToken.None
                );
            }
            socket.Dispose();
        }
    }

    public async Task BroadcastManager(string message)
    {
        byte[] buffer = Encoding.UTF8.GetBytes(message);
        var segment = new ArraySegment<byte>(buffer);

        foreach(var pair in _sockets)
        {
            var socket = pair.Value;
            if(socket.State == WebSocketState.Open)
            {
                await socket.SendAsync(
                    buffer: segment,
                    messageType: WebSocketMessageType.Text,
                    endOfMessage: true,
                    cancellationToken: CancellationToken.None
                );
            }
        }
    }

    public async Task SendToSocket(WebSocket socket, string message)
    {
    if (socket.State != WebSocketState.Open) return;

    byte[] buffer = Encoding.UTF8.GetBytes(message);
    await socket.SendAsync(
        buffer: new ArraySegment<byte>(buffer),
        messageType: WebSocketMessageType.Text,
        endOfMessage: true,
        cancellationToken: CancellationToken.None
    );
    }

}
