using System.Net;
using System.Net.WebSockets;
using System.Text;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using WebSocketExample.Services;

namespace WebSocketExample.Controllers
{
    [Route("api/[controller]")]
    [ApiController]
    public class ChatController : ControllerBase
    {
        private readonly ChatConnectionService _socketService;

        private static readonly List<string> _history = new();
        private static readonly object _lock = new();

        public ChatController(ChatConnectionService socketService)
        {
            _socketService = socketService;
        }

        [HttpGet]
        [Route("ws")]
        public async Task Connect([FromQuery] string username = $"user")
        {
            if (!HttpContext.WebSockets.IsWebSocketRequest)
            {
                HttpContext.Response.StatusCode = StatusCodes.Status400BadRequest;
                return;
            }

            using WebSocket webSocket = await HttpContext.WebSockets.AcceptWebSocketAsync();

            string connectionId = _socketService.AddSocket(webSocket);

            List<string> oldMessages;
            lock (_lock)
            {
                oldMessages = new List<string>(_history);
            }

            foreach (string msg in oldMessages)
            {
                await _socketService.SendToSocket(webSocket, msg);
            }

            await _socketService.BroadcastManager($"{username} joined to cool chat");

            await RecieveMessageAsync(webSocket, connectionId, username);
        }

        private async Task RecieveMessageAsync(WebSocket socket, string connectionId, string username)
        {
            var buffer = new byte[1024 * 4];
            try
            {
                while (socket.State == WebSocketState.Open)
                {
                    var result = await socket.ReceiveAsync(
                        buffer: new ArraySegment<byte>(buffer),
                        cancellationToken: CancellationToken.None
                    );

                    if (result.MessageType == WebSocketMessageType.Close) break;

                    if (result.MessageType == WebSocketMessageType.Text)
                    {
                        string receivedMessage = Encoding.UTF8.GetString(buffer, 0, result.Count);
                        string fullMessage = $"[{DateTime.Now}] {username}: {receivedMessage}";

                        lock (_lock)
                        {
                            _history.Add(fullMessage);
                            if (_history.Count > 200) _history.RemoveAt(0);
                        }

                        await _socketService.BroadcastManager(fullMessage);
                    }
                }
            }
            catch (System.Exception)
            {
                // якщо неочіуквано відключається користувач оброблюємо тут
            }
            finally
            {
                await _socketService.RemoveWebSokcet(connectionId);
                await _socketService.BroadcastManager($"{username} left from chat");
            }
        }
    }
}