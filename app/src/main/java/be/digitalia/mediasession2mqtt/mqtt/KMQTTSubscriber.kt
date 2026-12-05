package be.digitalia.mediasession2mqtt.mqtt

import be.digitalia.mediasession2mqtt.BuildConfig
import io.github.davidepianca98.MQTTClient
import io.github.davidepianca98.mqtt.MQTTVersion
import io.github.davidepianca98.mqtt.Subscription
import io.github.davidepianca98.mqtt.packets.Qos
import io.github.davidepianca98.mqtt.packets.mqttv5.ReasonCode
import io.github.davidepianca98.mqtt.packets.mqttv5.SubscriptionOptions
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.withContext
import java.util.concurrent.Executors

/**
 * Long-lived MQTT connection that subscribes to topics and reports live messages.
 *
 * [KMQTTClient] only connects to publish, so receiving needs this separate connection.
 * It runs on its own thread because the KMQTT client is not thread safe.
 */
@OptIn(ExperimentalUnsignedTypes::class)
class KMQTTSubscriber(private val connectionSettings: MQTTConnectionSettings) {

    /**
     * Subscribe to [topics] and call [onMessage] for each live message until cancelled.
     * Reconnects after any failure. [onMessage] runs on the MQTT thread and must not block.
     * Retained messages are ignored, so a stale command is never replayed after a reconnection.
     */
    suspend fun subscribe(
        qosLevel: MQTTQoSLevel,
        topics: List<String>,
        onMessage: (topic: String, payload: String) -> Unit
    ) {
        val executor = Executors.newSingleThreadExecutor()
        try {
            val dispatcher = executor.asCoroutineDispatcher()
            while (true) {
                try {
                    withContext(dispatcher) {
                        runSession(qosLevel, topics, onMessage)
                    }
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    // Connection failed or lost: retry after a delay
                }
                delay(RETRY_DELAY_MILLIS)
            }
        } finally {
            executor.shutdown()
        }
    }

    /**
     * Connect, subscribe and process messages until disconnected or cancelled.
     * Each step() waits at most 250 ms for incoming data, so the loop doesn't spin.
     */
    private suspend fun runSession(
        qosLevel: MQTTQoSLevel,
        topics: List<String>,
        onMessage: (topic: String, payload: String) -> Unit
    ) {
        val client = createClient(onMessage)
        try {
            val options = SubscriptionOptions(qos = Qos.entries[qosLevel.ordinal])
            // Queued by the client until the CONNACK packet is received
            client.subscribe(topics.map { Subscription(it, options) })
            while (client.isRunning()) {
                currentCoroutineContext().ensureActive()
                client.step()
            }
        } finally {
            if (client.isRunning()) {
                try {
                    client.disconnect(ReasonCode.SUCCESS)
                } catch (_: Exception) {
                }
            }
        }
    }

    private fun createClient(onMessage: (topic: String, payload: String) -> Unit): MQTTClient {
        val mqttVersion = when (connectionSettings.protocolVersion) {
            MQTTConnectionSettings.ProtocolVersion.MQTT3_1_1 -> MQTTVersion.MQTT3_1_1
            MQTTConnectionSettings.ProtocolVersion.MQTT5 -> MQTTVersion.MQTT5
        }
        val authentication = connectionSettings.authentication
        return MQTTClient(
            mqttVersion = mqttVersion,
            address = connectionSettings.hostname,
            port = connectionSettings.port,
            tls = null,
            // Long-lived connection: ping the broker so both sides detect a dead connection
            keepAlive = KEEP_ALIVE_SECONDS,
            webSocket = null,
            userName = authentication?.username,
            password = authentication?.password?.encodeToByteArray()?.toUByteArray(),
            connackTimeout = 10,
            connectTimeout = 10,
            debugLog = BuildConfig.DEBUG,
        ) { publish ->
            if (!publish.retain) {
                val payload = publish.payload?.toByteArray()?.decodeToString().orEmpty()
                onMessage(publish.topicName, payload)
            }
        }
    }

    private companion object {
        const val KEEP_ALIVE_SECONDS = 30
        const val RETRY_DELAY_MILLIS = 5000L
    }
}
