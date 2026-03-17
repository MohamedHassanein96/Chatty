using Chatty.Models;
using Microsoft.AspNetCore.SignalR;
using System.Collections.Concurrent;

namespace Chatty.Hubs
{
    public class ChatHub : Hub
    {
        // Thread-safe Collections
        private static ConcurrentDictionary<string, ConcurrentBag<string>> userRooms = new();
        private static ConcurrentDictionary<string, string> userConnections = new();
        private static ConcurrentBag<Message> messages = new();

        // الانضمام لغرفة محددة
        public async Task JoinSpecificChatRoom(UserConnection userConnection)
        {
            string userId = userConnection.UserId;
            string room = userConnection.ChatRoom;

            // تسجيل connectionId الحالي بطريقة Thread-safe
            userConnections.AddOrUpdate(userId, Context.ConnectionId, (key, oldValue) => Context.ConnectionId);

            // إنشاء قائمة الغرف للمستخدم إذا لم تكن موجودة
            userRooms.TryAdd(userId, new ConcurrentBag<string>());

            // إضافة الغرفة إذا لم تكن موجودة مسبقًا
            bool isNewRoom = false;
            if (!userRooms[userId].Contains(room))
            {
                userRooms[userId].Add(room);
                isNewRoom = true;
            }

            // إضافة المستخدم إلى SignalR Group
            await Groups.AddToGroupAsync(Context.ConnectionId, room);

            // إرسال رسالة join مرة واحدة لكل مستخدم لكل غرفة
            if (isNewRoom)
            {
                await Clients.Group(room)
                    .SendAsync("ReceiveMessage", room, "System", $"{userId} joined {room}");
            }

            // إرسال الرسائل القديمة
            var roomMessages = messages
                .Where(x => x.Room.Equals(room, StringComparison.OrdinalIgnoreCase))
                .ToList();

            await Clients.Caller.SendAsync("ReceiveExistingMessages", roomMessages);
        }

        // إرسال رسالة
        public async Task SendMessage(string room, string userId, string message)
        {
            if (!userRooms.ContainsKey(userId) || !userRooms[userId].Contains(room))
                return;

            var msg = new Message
            {
                Sender = userId,
                Content = message,
                Room = room
            };
            messages.Add(msg); // Thread-safe مع ConcurrentBag

            await Clients.Group(room).SendAsync("ReceiveMessage", room, userId, message);
        }

        public override async Task OnConnectedAsync()
        {
            var http = Context.GetHttpContext();
            if (http != null)
            {
                string userId = http.Request.Query["userId"]!;
                if (!string.IsNullOrEmpty(userId))
                {
                    userConnections.AddOrUpdate(userId, Context.ConnectionId, (key, oldValue) => Context.ConnectionId);

                    if (userRooms.ContainsKey(userId))
                    {
                        foreach (var room in userRooms[userId])
                            await Groups.AddToGroupAsync(Context.ConnectionId, room);
                    }
                }
            }
            await base.OnConnectedAsync();
        }

        public override async Task OnDisconnectedAsync(Exception? exception)
        {
            var user = userConnections.FirstOrDefault(x => x.Value == Context.ConnectionId);
            if (!string.IsNullOrEmpty(user.Key))
                userConnections.TryRemove(user.Key, out _);

            await base.OnDisconnectedAsync(exception);
        }
    }
}