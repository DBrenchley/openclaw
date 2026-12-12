package ai.openclaw.app.node

import ai.openclaw.app.gateway.GatewaySession
import android.content.Context
import android.util.Log
import com.hierynomus.msdtyp.AccessMask
import com.hierynomus.mssmb2.SMB2CreateDisposition
import com.hierynomus.mssmb2.SMB2CreateOptions
import com.hierynomus.mssmb2.SMB2ShareAccess
import com.hierynomus.smbj.SMBClient
import com.hierynomus.smbj.SmbConfig
import com.hierynomus.smbj.auth.AuthenticationContext
import com.hierynomus.smbj.share.DiskShare
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.longOrNull
import kotlinx.serialization.json.put
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.MultipartBody
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.asRequestBody
import java.io.File
import java.io.FileOutputStream
import java.net.URLEncoder
import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.EnumSet
import java.util.concurrent.TimeUnit

class EosShowfileHandler(
  private val context: Context,
  private val httpClient: OkHttpClient = defaultHttpClient(),
  private val defaultGatewayHostProvider: () -> String? = { null },
  private val defaultUploadTokenProvider: () -> String? = { null },
) {
  data class RemoteShowfile(
    val name: String,
    val relativePath: String,
    val sizeBytes: Long,
    val lastModifiedMs: Long,
  )

  private data class VpsUploadOutcome(
    val httpStatus: Int,
    val remoteFile: String?,
    val slot: String?,
    val tag: String?,
    val bytes: Long?,
    val sha256: String?,
  )

  suspend fun handleListShows(paramsJson: String?): GatewaySession.InvokeResult {
    return try {
      val params = parseJsonParamsObject(paramsJson)
        ?: return nodeInvokeError("INVALID_REQUEST", "eos.listShows requires a JSON object")

      val host = params.stringParam("host")
        ?: return nodeInvokeError("INVALID_REQUEST", "eos.listShows requires \"host\"")
      val shareName = params.stringParam("share") ?: "ShowFiles"
      val subDir = params.stringParam("subDir")?.trim('/') ?: ""
      val username = params.stringParam("username") ?: ""
      val password = params.stringParam("password") ?: ""
      val domain = params.stringParam("domain") ?: ""
      val timeoutMs = (params.intParam("timeoutMs") ?: 5_000).coerceIn(500, 30_000).toLong()

      val shows = withContext(Dispatchers.IO) {
        withDiskShare(host, shareName, username, password, domain, timeoutMs) { share ->
          listEosShowfiles(share, subDir)
        }
      }

      val result = buildJsonObject {
        put("ok", true)
        put("host", host)
        put("share", shareName)
        put("subDir", subDir)
        put("count", shows.size)
        put(
          "shows",
          buildJsonArray {
            shows.forEach { show ->
              add(
                buildJsonObject {
                  put("name", show.name)
                  put("path", show.relativePath)
                  put("sizeBytes", show.sizeBytes)
                  put("lastModifiedMs", show.lastModifiedMs)
                  put("exceedsNodeInvokeLimit", show.sizeBytes > NODE_INVOKE_MAX_BYTES)
                },
              )
            }
          },
        )
      }

      GatewaySession.InvokeResult.ok(result.toString())
    } catch (e: Exception) {
      Log.e(TAG, "eos.listShows failed", e)
      nodeInvokeError("EOS_LIST_SHOWS_FAILED", e.message ?: "eos.listShows failed")
    }
  }

  suspend fun handlePullShow(paramsJson: String?): GatewaySession.InvokeResult {
    return try {
      val params = parseJsonParamsObject(paramsJson)
        ?: return nodeInvokeError("INVALID_REQUEST", "eos.pullShow requires a JSON object")

      val host = params.stringParam("host")
        ?: return nodeInvokeError("INVALID_REQUEST", "eos.pullShow requires \"host\"")
      val shareName = params.stringParam("share") ?: "ShowFiles"
      val subDir = params.stringParam("subDir")?.trim('/') ?: ""
      val requestedFile = params.stringParam("fileName")
      val venueLabel = params.stringParam("venueLabel") ?: params.stringParam("consoleLabel")
      val username = params.stringParam("username") ?: ""
      val password = params.stringParam("password") ?: ""
      val domain = params.stringParam("domain") ?: ""
      val timeoutMs = (params.intParam("timeoutMs") ?: 10_000).coerceIn(500, 60_000).toLong()

      val skipUpload = params.boolParam("skipUpload") ?: false
      val resolvedUploadUrl = if (skipUpload) {
        null
      } else {
        params.stringParam("uploadUrl") ?: buildDefaultUploadUrl(defaultGatewayHostProvider())
      }
      val resolvedToken = params.stringParam("bearerToken") ?: defaultUploadTokenProvider()
      val deleteLocalAfterUpload = params.boolParam("deleteLocalAfterUpload") ?: false

      val stagingDir = File(context.filesDir, STAGING_DIR_NAME).apply { mkdirs() }

      val outcome = withContext(Dispatchers.IO) {
        withDiskShare(host, shareName, username, password, domain, timeoutMs) { share ->
          val target = if (requestedFile != null) {
            val cleanName = requestedFile.trim('/')
            val smbPath = if (subDir.isEmpty()) cleanName else "$subDir/$cleanName"
            val fileInfo = share.getFileInformation(smbPath)
            RemoteShowfile(
              name = cleanName.substringAfterLast('/'),
              relativePath = smbPath,
              sizeBytes = fileInfo.standardInformation.endOfFile,
              lastModifiedMs = fileInfo.basicInformation.lastWriteTime.toEpochMillis(),
            )
          } else {
            listEosShowfiles(share, subDir).firstOrNull()
              ?: throw IllegalStateException("No .esf3d or .esf2 showfiles found on //$host/$shareName")
          }

          val safeLocalName = target.name.replace(Regex("[^a-zA-Z0-9._-]"), "_")
          val localFile = File(stagingDir, safeLocalName)
          val tempFile = File(stagingDir, "$safeLocalName.tmp")

          share.openFile(
            target.relativePath,
            EnumSet.of(AccessMask.GENERIC_READ),
            null,
            SMB2ShareAccess.ALL,
            SMB2CreateDisposition.FILE_OPEN,
            null,
          ).use { remoteFile ->
            remoteFile.inputStream.use { input ->
              FileOutputStream(tempFile).use { output ->
                input.copyTo(output, bufferSize = 65_536)
                output.fd.sync()
              }
            }
          }

          if (localFile.exists()) localFile.delete()
          check(tempFile.renameTo(localFile)) { "Failed to finalize staged showfile ${localFile.name}" }

          var uploadOutcome: VpsUploadOutcome? = null
          if (resolvedUploadUrl != null) {
            uploadOutcome = uploadFileToVps(
              file = localFile,
              uploadUrl = resolvedUploadUrl,
              bearerToken = resolvedToken,
              sourceHost = host,
              venueLabel = venueLabel,
            )
            if (deleteLocalAfterUpload) {
              localFile.delete()
            }
          }

          Triple(target, localFile, uploadOutcome)
        }
      }

      val (target, localFile, uploadOutcome) = outcome

      val result = buildJsonObject {
        put("ok", true)
        put("fileName", target.name)
        put("remotePath", target.relativePath)
        put("sizeBytes", target.sizeBytes)
        put("lastModifiedMs", target.lastModifiedMs)
        put("localPath", localFile.absolutePath)
        put("relativeStagingPath", "$STAGING_DIR_NAME/${localFile.name}")
        put("exceedsNodeInvokeLimit", target.sizeBytes > NODE_INVOKE_MAX_BYTES)
        put("uploadedToVps", uploadOutcome != null)
        if (uploadOutcome != null) {
          put("uploadUrl", resolvedUploadUrl)
          put("uploadHttpStatus", uploadOutcome.httpStatus)
          uploadOutcome.slot?.let { put("vpsSlot", it) }
          uploadOutcome.tag?.let { put("vpsTag", it) }
          uploadOutcome.remoteFile?.let {
            put("vpsFileName", it)
            put("vpsContainerPath", "/home/node/.openclaw/showfiles/$it")
          }
          uploadOutcome.bytes?.let { put("vpsSavedBytes", it) }
          uploadOutcome.sha256?.let { put("vpsSha256", it) }
        }
      }

      GatewaySession.InvokeResult.ok(result.toString())
    } catch (e: Exception) {
      Log.e(TAG, "eos.pullShow failed", e)
      nodeInvokeError("EOS_PULL_SHOW_FAILED", e.message ?: "eos.pullShow failed")
    }
  }
  suspend fun handlePushShow(paramsJson: String?): GatewaySession.InvokeResult {
    return try {
      val params = parseJsonParamsObject(paramsJson)
        ?: return nodeInvokeError("INVALID_REQUEST", "eos.pushShow requires a JSON object")

      val host = params.stringParam("host")
        ?: return nodeInvokeError("INVALID_REQUEST", "eos.pushShow requires \"host\"")
      val vpsFileName = params.stringParam("vpsFileName")
        ?: return nodeInvokeError("INVALID_REQUEST", "eos.pushShow requires \"vpsFileName\"")

      val shareName = params.stringParam("share") ?: "ShowFiles"
      val subDir = (params.stringParam("subDir") ?: "Restored").trim('/')
      val rawTargetName = params.stringParam("targetFileName") ?: vpsFileName
      val safeTargetName = rawTargetName.substringAfterLast('/').replace(Regex("[^a-zA-Z0-9._-]"), "_")
      val ext = safeTargetName.substringAfterLast('.', "").lowercase()
      if (ext != "esf3d" && ext != "esf2") {
        return nodeInvokeError("INVALID_REQUEST", "targetFileName must end with .esf3d or .esf2")
      }

      val username = params.stringParam("username") ?: ""
      val password = params.stringParam("password") ?: ""
      val domain = params.stringParam("domain") ?: ""
      val timeoutMs = (params.intParam("timeoutMs") ?: 15_000).coerceIn(500, 60_000).toLong()
      val deleteLocalAfterPush = params.boolParam("deleteLocalAfterPush") ?: true

      val resolvedDownloadUrl = params.stringParam("downloadUrl")
        ?: buildDefaultDownloadUrl(defaultGatewayHostProvider(), vpsFileName)
        ?: return nodeInvokeError("INVALID_REQUEST", "eos.pushShow requires \"downloadUrl\" or configured gateway host")
      val resolvedToken = params.stringParam("bearerToken") ?: defaultUploadTokenProvider()

      val stagingDir = File(context.filesDir, STAGING_DIR_NAME).apply { mkdirs() }
      val stagedFile = File(stagingDir, "restore_$safeTargetName")

      val outcome = withContext(Dispatchers.IO) {
        val (downloadedBytes, sha256) = downloadFileFromVps(
          downloadUrl = resolvedDownloadUrl,
          bearerToken = resolvedToken,
          destFile = stagedFile,
        )

        val remoteSmbPath = if (subDir.isEmpty()) safeTargetName else "$subDir/$safeTargetName"

        withDiskShare(host, shareName, username, password, domain, timeoutMs) { share ->
          if (subDir.isNotEmpty() && !share.folderExists(subDir)) {
            var current = ""
            for (segment in subDir.split('/').filter { it.isNotEmpty() }) {
              current = if (current.isEmpty()) segment else "$current/$segment"
              if (!share.folderExists(current)) {
                share.mkdir(current)
              }
            }
          }

          share.openFile(
            remoteSmbPath,
            EnumSet.of(AccessMask.GENERIC_WRITE),
            null,
            SMB2ShareAccess.ALL,
            SMB2CreateDisposition.FILE_OVERWRITE_IF,
            EnumSet.of(SMB2CreateOptions.FILE_NON_DIRECTORY_FILE),
          ).use { remoteFile ->
            stagedFile.inputStream().use { input ->
              remoteFile.outputStream.use { output ->
                input.copyTo(output, bufferSize = 65_536)
              }
            }
          }
        }

        if (deleteLocalAfterPush) {
          stagedFile.delete()
        }

        Triple(remoteSmbPath, downloadedBytes, sha256)
      }

      val (remoteSmbPath, downloadedBytes, sha256) = outcome

      val result = buildJsonObject {
        put("ok", true)
        put("host", host)
        put("share", shareName)
        put("restoredPath", remoteSmbPath)
        put("fileName", safeTargetName)
        put("bytes", downloadedBytes)
        put("sha256", sha256)
      }

      GatewaySession.InvokeResult.ok(result.toString())
    } catch (e: Exception) {
      Log.e(TAG, "eos.pushShow failed", e)
      nodeInvokeError("EOS_PUSH_SHOW_FAILED", e.message ?: "eos.pushShow failed")
    }
  }

  private fun buildDefaultUploadUrl(rawGatewayHost: String?): String? {
    val cleanHost = sanitizeGatewayHost(rawGatewayHost) ?: return null
    return "https://$cleanHost/eos/upload"
  }

  private fun buildDefaultDownloadUrl(rawGatewayHost: String?, fileName: String): String? {
    val cleanHost = sanitizeGatewayHost(rawGatewayHost) ?: return null
    val encoded = URLEncoder.encode(fileName.trim(), StandardCharsets.UTF_8.toString())
    return "https://$cleanHost/eos/download/$encoded"
  }

  private fun sanitizeGatewayHost(rawGatewayHost: String?): String? =
    rawGatewayHost
      ?.trim()
      ?.removePrefix("https://")
      ?.removePrefix("http://")
      ?.removePrefix("wss://")
      ?.removePrefix("ws://")
      ?.substringBefore("/")
      ?.substringBefore(":")
      ?.takeIf { it.isNotEmpty() }

  private fun <T> withDiskShare(
    host: String,
    shareName: String,
    username: String,
    password: String,
    domain: String,
    timeoutMs: Long,
    block: (DiskShare) -> T,
  ): T {
    val config = SmbConfig.builder()
      .withTimeout(timeoutMs, TimeUnit.MILLISECONDS)
      .withSoTimeout(timeoutMs, TimeUnit.MILLISECONDS)
      .build()

    SMBClient(config).use { client ->
      client.connect(host).use { connection ->
        val auth = if (username.isEmpty() && password.isEmpty()) {
          AuthenticationContext.anonymous()
        } else {
          AuthenticationContext(username, password.toCharArray(), domain)
        }
        connection.authenticate(auth).use { session ->
          val share = session.connectShare(shareName) as? DiskShare
            ?: throw IllegalStateException("Share \"$shareName\" on $host is not a disk share")
          share.use {
            return block(it)
          }
        }
      }
    }
  }

  private fun listEosShowfiles(share: DiskShare, subDir: String): List<RemoteShowfile> {
    val entries = share.list(subDir)
    return entries
      .asSequence()
      .filter { item ->
        val name = item.fileName
        name != "." && name != ".." &&
          (name.endsWith(".esf3d", ignoreCase = true) || name.endsWith(".esf2", ignoreCase = true))
      }
      .map { item ->
        val relPath = if (subDir.isEmpty()) item.fileName else "$subDir/${item.fileName}"
        RemoteShowfile(
          name = item.fileName,
          relativePath = relPath,
          sizeBytes = item.endOfFile,
          lastModifiedMs = item.lastWriteTime.toEpochMillis(),
        )
      }
      .sortedByDescending { it.lastModifiedMs }
      .toList()
  }
  private fun uploadFileToVps(
    file: File,
    uploadUrl: String,
    bearerToken: String?,
    sourceHost: String,
    venueLabel: String? = null,
  ): VpsUploadOutcome {
    val multipartBuilder = MultipartBody.Builder()
      .setType(MultipartBody.FORM)
      .addFormDataPart("sourceHost", sourceHost)
      .addFormDataPart("fileName", file.name)

    if (!venueLabel.isNullOrBlank()) {
      multipartBuilder.addFormDataPart("venueLabel", venueLabel.trim())
    }

    multipartBuilder.addFormDataPart(
      "file",
      file.name,
      file.asRequestBody("application/octet-stream".toMediaType()),
    )

    val requestBuilder = Request.Builder()
      .url(uploadUrl)
      .post(multipartBuilder.build())

    if (!bearerToken.isNullOrBlank()) {
      requestBuilder.header("Authorization", "Bearer ${bearerToken.trim()}")
    }

    httpClient.newCall(requestBuilder.build()).execute().use { response ->
      val bodyStr = response.body.string()
      val parsed = runCatching { Json.parseToJsonElement(bodyStr).jsonObject }.getOrNull()

      if (!response.isSuccessful) {
        val errDetail =
          if (parsed != null) {
            (parsed["error"] as? JsonPrimitive)?.content ?: bodyStr.take(200)
          } else {
            bodyStr.take(200)
          }
        throw IllegalStateException("VPS upload failed with HTTP ${response.code}: $errDetail")
      }

      if (parsed == null) {
        return VpsUploadOutcome(
          httpStatus = response.code,
          remoteFile = null,
          slot = null,
          tag = null,
          bytes = null,
          sha256 = null,
        )
      }

      val okFlag = (parsed["ok"] as? JsonPrimitive)?.booleanOrNull ?: true
      if (!okFlag) {
        val errDetail = (parsed["error"] as? JsonPrimitive)?.content ?: "receiver_rejected"
        throw IllegalStateException("VPS receiver error: $errDetail")
      }

      return VpsUploadOutcome(
        httpStatus = response.code,
        remoteFile = (parsed["file"] as? JsonPrimitive)?.content,
        slot = (parsed["slot"] as? JsonPrimitive)?.content,
        tag = (parsed["tag"] as? JsonPrimitive)?.content,
        bytes = (parsed["bytes"] as? JsonPrimitive)?.longOrNull,
        sha256 = (parsed["sha256"] as? JsonPrimitive)?.content,
      )
    }
  }

  private fun downloadFileFromVps(
    downloadUrl: String,
    bearerToken: String?,
    destFile: File,
  ): Pair<Long, String> {
    val requestBuilder = Request.Builder()
      .url(downloadUrl)
      .get()

    if (!bearerToken.isNullOrBlank()) {
      requestBuilder.header("Authorization", "Bearer ${bearerToken.trim()}")
    }

    val tempFile = File(destFile.parentFile, "${destFile.name}.tmp")
    httpClient.newCall(requestBuilder.build()).execute().use { response ->
      if (!response.isSuccessful) {
        val errText = response.body.string().take(200)
        throw IllegalStateException("VPS download failed with HTTP ${response.code}: $errText")
      }

      val digest = MessageDigest.getInstance("SHA-256")
      var totalBytes = 0L

      response.body.byteStream().use { input ->
        FileOutputStream(tempFile).use { output ->
          val buffer = ByteArray(65_536)
          while (true) {
            val read = input.read(buffer)
            if (read == -1) break
            digest.update(buffer, 0, read)
            output.write(buffer, 0, read)
            totalBytes += read
          }
          output.fd.sync()
        }
      }

      if (destFile.exists()) destFile.delete()
      check(tempFile.renameTo(destFile)) { "Failed to finalize downloaded showfile ${destFile.name}" }

      val shaHex = digest.digest().joinToString("") { "%02x".format(it) }
      return totalBytes to shaHex
    }
  }

  private fun JsonObject.stringParam(key: String): String? =
    (this[key] as? JsonPrimitive)?.content?.trim()?.takeIf { it.isNotEmpty() }

  private fun JsonObject.intParam(key: String): Int? =
    (this[key] as? JsonPrimitive)?.content?.trim()?.toIntOrNull()

  private fun JsonObject.boolParam(key: String): Boolean? {
    val raw = (this[key] as? JsonPrimitive)?.content?.trim()?.lowercase() ?: return null
    return when (raw) {
      "true", "1" -> true
      "false", "0" -> false
      else -> null
    }
  }

  companion object {
    private const val TAG = "EosShowfileHandler"
    private const val STAGING_DIR_NAME = "eos_showfiles"
    private const val NODE_INVOKE_MAX_BYTES = 16L * 1024L * 1024L

    private fun defaultHttpClient(): OkHttpClient =
      OkHttpClient.Builder()
        .connectTimeout(15, TimeUnit.SECONDS)
        .writeTimeout(300, TimeUnit.SECONDS)
        .readTimeout(300, TimeUnit.SECONDS)
        .build()
  }
}
