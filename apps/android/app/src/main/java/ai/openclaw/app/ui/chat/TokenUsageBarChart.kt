package ai.openclaw.app.ui.chat

import ai.openclaw.app.ui.design.ClawTheme
import androidx.compose.animation.core.animateFloatAsState
import androidx.compose.animation.core.tween
import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.Immutable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableIntStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.geometry.CornerRadius
import androidx.compose.ui.geometry.Offset
import androidx.compose.ui.geometry.Size
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import org.json.JSONObject
import java.net.HttpURLConnection
import java.net.URL
import java.net.URLEncoder
import java.util.Locale
import kotlin.math.max

@Immutable
internal data class TokenUsageSnapshot(
  val tokensPurchased: Long = 0L,
  val tokensPurchasedHistory: Long = 0L,
  val tokensUsed: Long = 0L,
  val billedUsd: Double = 0.0,
  val balanceUsd: Double = 0.0,
  val depositedUsd: Double = 0.0,
  val usedUsd: Double = 0.0,
  val gatewayHost: String? = null,
) {
  val tokenBalance: Long
    get() = (tokensPurchased - tokensUsed).coerceAtLeast(0L)
}

@Composable
internal fun TokenUsagePromptChart(
  usage: TokenUsageSnapshot,
  pendingRunCount: Int,
  onPromptFinished: suspend () -> Unit,
  modifier: Modifier = Modifier,
) {
  var previousPendingCount by remember { mutableIntStateOf(pendingRunCount) }
  LaunchedEffect(pendingRunCount) {
    if (previousPendingCount > 0 && pendingRunCount == 0) {
      onPromptFinished()
    }
    previousPendingCount = pendingRunCount
  }
  TokenUsageBarChart(usage = usage, modifier = modifier)
}

@Composable
internal fun TokenUsageBarChart(
  usage: TokenUsageSnapshot,
  modifier: Modifier = Modifier,
) {
  val colors = ClawTheme.colors
  val credited = if (usage.depositedUsd > 0.0) usage.depositedUsd else max(0.0, usage.balanceUsd + usage.billedUsd)
  val used = if (usage.usedUsd > 0.0) usage.usedUsd else max(0.0, usage.billedUsd)
  val balance = max(0.0, usage.balanceUsd)
  val maxUsd = max(0.01, max(credited, max(used, balance)))
  val creditedFraction by animateFloatAsState(targetValue = (credited / maxUsd).toFloat().coerceIn(0f, 1f), animationSpec = tween(durationMillis = 350), label = "creditedUsdBar")
  val usedFraction by animateFloatAsState(targetValue = (used / maxUsd).toFloat().coerceIn(0f, 1f), animationSpec = tween(durationMillis = 350), label = "usedUsdBar")
  val balanceFraction by animateFloatAsState(targetValue = (balance / maxUsd).toFloat().coerceIn(0f, 1f), animationSpec = tween(durationMillis = 350), label = "balanceUsdBar")
  val bars = listOf(
    TokenBarEntry("Credited", credited, creditedFraction, colors.secondary),
    TokenBarEntry("Used", used, usedFraction, colors.warning),
    TokenBarEntry("Balance", balance, balanceFraction, colors.accent),
  )
  Surface(modifier = modifier.fillMaxWidth(), shape = RoundedCornerShape(ClawTheme.radii.panel), color = colors.surface, border = BorderStroke(1.dp, colors.border)) {
    Column(modifier = Modifier.fillMaxWidth().padding(ClawTheme.spacing.sm), verticalArrangement = Arrangement.spacedBy(ClawTheme.spacing.xs)) {
      Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween, verticalAlignment = Alignment.CenterVertically) {
        Text(text = "Token Usage", style = ClawTheme.type.section, color = colors.text)
        Text(text = String.format(Locale.ROOT, "$%.2f bal \u00B7 $%.2f used", balance, used), style = ClawTheme.type.mono, color = colors.textMuted)
      }
      Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(ClawTheme.spacing.xs)) {
        for (bar in bars) {
          Text(text = String.format(Locale.ROOT, "$%.2f", bar.value), style = ClawTheme.type.mono, color = bar.color, textAlign = TextAlign.Center, maxLines = 1, overflow = TextOverflow.Ellipsis, modifier = Modifier.weight(1f))
        }
      }
      Canvas(modifier = Modifier.fillMaxWidth().height(120.dp)) {
        for (i in 0..3) {
          val y = size.height * (i.toFloat() / 3f)
          drawLine(color = colors.border, start = Offset(0f, y), end = Offset(size.width, y), strokeWidth = 1.dp.toPx())
        }
        val slotWidth = size.width / bars.size
        val barWidth = (slotWidth * 0.44f).coerceAtMost(48.dp.toPx())
        val corner = CornerRadius(6.dp.toPx(), 6.dp.toPx())
        val minVisibleHeight = 4.dp.toPx()
        bars.forEachIndexed { index, bar ->
          val barHeight = if (bar.value <= 0.0) 0f else max(minVisibleHeight, size.height * bar.fraction)
          if (barHeight > 0f) {
            val left = slotWidth * index + (slotWidth - barWidth) / 2f
            val top = size.height - barHeight
            drawRoundRect(color = bar.color, topLeft = Offset(left, top), size = Size(barWidth, barHeight), cornerRadius = corner)
          }
        }
      }
      Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.spacedBy(ClawTheme.spacing.xs), verticalAlignment = Alignment.CenterVertically) {
        for (bar in bars) {
          Text(text = bar.label, style = ClawTheme.type.caption, color = colors.textMuted, textAlign = TextAlign.Center, maxLines = 1, overflow = TextOverflow.Ellipsis, modifier = Modifier.weight(1f))
        }
      }
    }
  }
}

private data class TokenBarEntry(val label: String, val value: Double, val fraction: Float, val color: Color)

private fun formatTokenCount(count: Long): String = when {
  count >= 1_000_000L -> String.format(Locale.ROOT, "%.1fM", count / 1_000_000.0)
  count >= 1_000L -> String.format(Locale.ROOT, "%.1fK", count / 1_000.0)
  else -> count.toString()
}

private fun parseTokenUsageResponse(body: String): TokenUsageSnapshot? {
  val json = JSONObject(body)
  if (!json.optBoolean("ok", false)) return null
  val purchased = json.optLong("tokens_purchased", 0L)
  val history = json.optLong("tokens_purchased_history", purchased)
  return TokenUsageSnapshot(tokensPurchased = purchased, tokensPurchasedHistory = history, tokensUsed = json.optLong("tokens_used", 0L), billedUsd = json.optDouble("billed_usd", 0.0), balanceUsd = json.optDouble("balance_usd", 0.0), depositedUsd = json.optDouble("deposited_usd", 0.0), usedUsd = json.optDouble("used_usd", 0.0))
}

internal fun parseGatewaySlot(hostOrUrl: String?): Int? {
  val raw = hostOrUrl?.trim()?.takeIf { it.isNotEmpty() } ?: return null
  val host = raw.substringAfter("://", raw).substringBefore('/').substringBefore(':').lowercase(Locale.ROOT)
  val match = Regex("^user-(\\d+)\\.").find(host)
  if (match != null) return match.groupValues[1].toIntOrNull()?.takeIf { it >= 1 }
  if (host.endsWith(".ts.net")) return 1
  return null
}

internal suspend fun fetchTokenUsageFromSql(customerId: Int? = null, nodeToken: String? = null, gatewayHost: String? = null): TokenUsageSnapshot? = withContext(Dispatchers.IO) {
  val slot = parseGatewaySlot(gatewayHost)
  val tok = nodeToken?.trim()?.takeIf { it.isNotEmpty() }
  val host = gatewayHost?.trim()?.takeIf { it.isNotEmpty() }
  if (tok == null && slot == null && host == null && customerId == null) return@withContext null
  runCatching {
    val url = buildString {
      append("https://ldproai.com/api/token_usage.php?")
      val parts = mutableListOf<String>()
      if (slot != null) parts.add("slot=$slot")
      if (host != null) parts.add("gateway_host=" + URLEncoder.encode(host, "UTF-8"))
      if (tok != null) parts.add("node_token=" + URLEncoder.encode(tok, "UTF-8"))
      if (customerId != null && slot == null && tok == null) parts.add("customer_id=$customerId")
      append(parts.joinToString("&"))
    }
    val conn = (URL(url).openConnection() as HttpURLConnection).apply { connectTimeout = 5000; readTimeout = 5000 }
    try { if (conn.responseCode !in 200..299) return@withContext null; parseTokenUsageResponse(conn.inputStream.bufferedReader().use { it.readText() }) } finally { conn.disconnect() }
  }.getOrNull()
}

internal suspend fun recordTokenUsageToSql(customerId: Int? = null, sessionId: String, model: String, tokensIn: Long, tokensOut: Long, tokensCached: Long = 0L, nodeToken: String? = null, gatewayHost: String? = null): TokenUsageSnapshot? = withContext(Dispatchers.IO) {
  val slot = parseGatewaySlot(gatewayHost)
  val tok = nodeToken?.trim()?.takeIf { it.isNotEmpty() }
  val host = gatewayHost?.trim()?.takeIf { it.isNotEmpty() }
  if (tok == null && slot == null && host == null && customerId == null) return@withContext null
  runCatching {
    val payload = JSONObject().apply {
      if (slot != null) put("slot", slot)
      if (host != null) put("gateway_host", host)
      if (tok != null) put("node_token", tok)
      if (customerId != null && slot == null && tok == null) put("customer_id", customerId)
      put("session_id", sessionId); put("model", model); put("tokens_in", tokensIn); put("tokens_out", tokensOut); put("tokens_cached", tokensCached)
    }.toString()
    val conn = (URL("https://ldproai.com/api/token_usage.php").openConnection() as HttpURLConnection).apply { requestMethod = "POST"; doOutput = true; connectTimeout = 5000; readTimeout = 5000; setRequestProperty("Content-Type", "application/json; charset=utf-8") }
    try { conn.outputStream.use { it.write(payload.toByteArray(Charsets.UTF_8)) }; if (conn.responseCode !in 200..299) return@withContext null; parseTokenUsageResponse(conn.inputStream.bufferedReader().use { it.readText() }) } finally { conn.disconnect() }
  }.getOrNull()
}
