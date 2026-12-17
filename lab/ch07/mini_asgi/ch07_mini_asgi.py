"""ch07 教学实验件：手写最小 ASGI 应用（非案例仓内容，仅本章对照实验用）。

用途：展示「框架之前」的裸协议形态——ASGI 应用本质是一个可调用对象，
框架应用（FastAPI）对外暴露的正是同一种形态，对照实验按此对齐。
输入：服务器传入的 scope / receive / send 三件套。
Output：固定 JSON 响应，字节由本应用自行序列化并按协议事件序发出。
是否确定性：是（同请求同响应）。
复用提示：可被任意 ASGI 服务器直接运行；对照侧见 ch07_asgi_compare_run.py。
"""
import json

# 为什么标头提为模块常量：ASGI 标头是 (bytes, bytes) 二元组列表，
# 提前构造避免每请求重复编码，也与框架内「响应对象持有标头模板」的做法同构。
RESPONSE_HEADERS = [(b"content-type", b"application/json")]

# 为什么值用小写：ASGI 规定标头名与值均为字节且不做大小写归一，
# HTTP/1.1 语义上不区分大小写，但以小写字节直发可避免服务器侧再处理。
CONTENT_TYPE = b"application/json"


def _json_bytes(payload: dict) -> bytes:
    # 为什么集中单一序列化点：手写侧「应用自组响应字节」是对照实验 V3 的
    # 验证对象，单点序列化让实验脚本可直接引用本函数输出做字节级断言。
    return json.dumps(payload).encode("utf-8")


async def app(scope, receive, send):
    # 为什么先按 scope 类型分派：一个应用实例只有单一入口，会话级事件与
    # HTTP 请求共用同一可调用对象，应用必须自己分型；本实验只做请求面，
    # 会话级事件按协议最小回执（各回执一次完成）后立即返回，不展开逻辑。
    if scope["type"] == "lifespan":
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})
                return

    # 为什么不做路由表：本章要暴露的是 scope→字节响应的完整手作链路，
    # 固定响应足以看清每一帧事件；框架路由是本章后续小节的对照面。
    body = _json_bytes({"app": "mini-asgi", "path": scope["path"]})

    # 为什么分两帧发：协议要求先发 start 帧（状态码+标头）再发 body 帧，
    # 服务器收到 start 帧后即可向客户端发响应头，两帧之间可流式产出主体。
    await send({"type": "http.response.start", "status": 200,
                "headers": [(b"content-type", CONTENT_TYPE)]})
    await send({"type": "http.response.body", "body": body,
                # 为什么显式 more_body=False：宣告这是最后一帧，
                # 服务器据此结束本次请求的处理循环。
                "more_body": False})
