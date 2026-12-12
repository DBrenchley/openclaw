package ai.openclaw.app.node

import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.net.ServerSocket
import kotlin.concurrent.thread

class OscSendHandlerTest {
  private val handler = OscSendHandler(context = null)

  @Test
  fun buildAndDecodeOscPacketRoundTrip() {
    val raw = handler.buildOscPacket(
      address = "/eos/cue/1/fire",
      args = listOf(42, 0.75f, "go", true, false),
    )

    val decoded = handler.decodeOscPacket(raw)
    assertNotNull(decoded)
    assertEquals("/eos/cue/1/fire", decoded!!.address)
    assertEquals(",ifsTF", decoded.typeTags)
    assertEquals(listOf(42, 0.75f, "go", true, false), decoded.args)
  }

  @Test
  fun sendTcpSlipMultiReplyStreaming() = runBlocking {
    ServerSocket(0).use { server ->
      val port = server.localPort
      val serverThread = thread {
        server.accept().use { client ->
          val incoming = handler.readSlipFrame(client.getInputStream())
          assertNotNull(incoming)
          val decodedIn = handler.decodeOscPacket(incoming!!)
          assertEquals("/eos/get/cue/1/count", decodedIn?.address)

          val reply1 = handler.slipEncode(
            handler.buildOscPacket("/eos/out/get/cue/1/count", listOf(5)),
          )
          val reply2 = handler.slipEncode(
            handler.buildOscPacket("/eos/out/get/cue/1/list/0/1", listOf("cue-1")),
          )
          client.getOutputStream().apply {
            write(reply1)
            write(reply2)
            flush()
          }
        }
      }

      val res = handler.handleOscSend(
        """{"host":"127.0.0.1","port":$port,"address":"/eos/get/cue/1/count","expectReply":true,"maxReplies":2,"persistent":false}""",
      )
      serverThread.join(2000)

      assertTrue(res.ok)
      val payload = Json.parseToJsonElement(res.payloadJson!!).jsonObject
      assertEquals("/eos/out/get/cue/1/count", payload["reply"]?.jsonObject?.get("address")?.jsonPrimitive?.content)
      assertEquals(2, payload["replies"]?.jsonArray?.size)
    }
  }

  @Test
  fun rejectMissingAddress() = runBlocking {
    val res = handler.handleOscSend("""{"host":"127.0.0.1"}""")
    assertFalse(res.ok)
  }
}
