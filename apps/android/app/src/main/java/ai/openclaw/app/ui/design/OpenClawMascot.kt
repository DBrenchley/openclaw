package ai.openclaw.app.ui.design

import ai.openclaw.app.R
import androidx.compose.foundation.Image
import androidx.compose.foundation.background
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.runtime.Composable
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.graphics.ColorFilter
import androidx.compose.ui.layout.ContentScale
import androidx.compose.ui.res.painterResource

/** LDproAI brand icon (replaces the legacy OpenClaw mascot). */
@Composable
fun OpenClawMascot(
  modifier: Modifier = Modifier,
  tint: Color? = null,
  contentDescription: String? = null,
  @Suppress("UNUSED_PARAMETER") mood: MascotMood = MascotMood.Idle,
) {
  Image(
    painter = painterResource(id = R.mipmap.ic_launcher_foreground),
    contentDescription = contentDescription,
    modifier = modifier.clip(CircleShape).background(Color(0xFF010A1B)),
    contentScale = ContentScale.Crop,
    colorFilter = tint?.let { ColorFilter.tint(it) },
  )
}
