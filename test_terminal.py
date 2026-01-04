import asyncio
import websockets
import sys

async def test_ws():
    uri = "ws://localhost:58091/ws/terminal/69bca970-ef99-4e7b-9dfa-1ea0bd64d05c"
    try:
        async with websockets.connect(uri) as websocket:
            print("Connected to WebSocket")
            # 发送 'ls\n' 指令
            await websocket.send("ls -F\n")
            print("Sent command: ls -F")
            # 等待响应
            try:
                while True:
                    response = await asyncio.wait_for(websocket.recv(), timeout=2.0)
                    print(f"Received: {response}")
            except asyncio.TimeoutError:
                print("No more output (timeout)")
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    asyncio.run(test_ws())
