package istudio.cl.regkm.service

import android.annotation.SuppressLint
import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.graphics.PixelFormat
import android.location.Location
import android.os.Looper
import android.view.Gravity
import android.view.View
import android.view.WindowManager
import androidx.compose.foundation.Canvas
import androidx.compose.foundation.background
import androidx.compose.foundation.gestures.detectDragGestures
import androidx.compose.foundation.gestures.detectTapGestures
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.fillMaxHeight
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.MyLocation
import androidx.compose.material.icons.filled.Pause
import androidx.compose.material.icons.filled.PlayArrow
import androidx.compose.material.icons.filled.Stop
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.IconButtonDefaults
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Slider
import androidx.compose.material3.Surface
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.input.pointer.pointerInput
import androidx.compose.ui.platform.ComposeView
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.core.app.NotificationCompat
import androidx.lifecycle.LifecycleService
import androidx.lifecycle.ViewModelStore
import androidx.lifecycle.ViewModelStoreOwner
import androidx.lifecycle.lifecycleScope
import androidx.lifecycle.setViewTreeLifecycleOwner
import androidx.lifecycle.setViewTreeViewModelStoreOwner
import androidx.savedstate.SavedStateRegistry
import androidx.savedstate.SavedStateRegistryController
import androidx.savedstate.SavedStateRegistryOwner
import androidx.savedstate.setViewTreeSavedStateRegistryOwner
import com.google.android.gms.location.FusedLocationProviderClient
import com.google.android.gms.location.LocationCallback
import com.google.android.gms.location.LocationRequest
import com.google.android.gms.location.LocationResult
import com.google.android.gms.location.LocationServices
import com.google.android.gms.location.Priority
import istudio.cl.regkm.MainActivity
import istudio.cl.regkm.R
import istudio.cl.regkm.data.AppDatabase
import istudio.cl.regkm.data.CongestionSegment
import istudio.cl.regkm.data.Session
import istudio.cl.regkm.data.SettingsDataStore
import istudio.cl.regkm.data.StopEvent
import istudio.cl.regkm.data.StopNodeRepository
import istudio.cl.regkm.ui.theme.RegKmTheme
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flatMapLatest
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.launch
import java.util.Locale

@OptIn(kotlinx.coroutines.ExperimentalCoroutinesApi::class)
class TrackingService : LifecycleService(), ViewModelStoreOwner, SavedStateRegistryOwner {

    private lateinit var fusedLocationClient: FusedLocationProviderClient
    private var lastLocation: Location? = null
    private lateinit var windowManager: WindowManager
    private var overlayView: View? = null
    private lateinit var settingsDataStore: SettingsDataStore
    private lateinit var stopNodeRepository: StopNodeRepository

    override val viewModelStore: ViewModelStore = ViewModelStore()
    private val savedStateRegistryController = SavedStateRegistryController.create(this)
    override val savedStateRegistry: SavedStateRegistry get() = savedStateRegistryController.savedStateRegistry

    // Stop detection state
    private var stoppedSince: Long? = null
    private var currentStopEvent: StopEvent? = null

    // Congestion detection state
    private data class SpeedSample(val speedKmh: Double, val timestamp: Long, val distanceKm: Double)
    private val recentSpeeds = mutableListOf<SpeedSample>()
    private var congestionStartTime: Long? = null
    private var congestionStartDistanceKm: Double = 0.0
    private var congestionMicroStops: Int = 0
    private val CONGESTION_SPEED_THRESHOLD = 15.0
    private val CONGESTION_MIN_DURATION_MS = 30_000L

    // Pause tracking
    private var pauseStartTime: Long? = null

    companion object {
        private const val NOTIFICATION_CHANNEL_ID = "tracking_channel"
        private const val NOTIFICATION_ID = 1

        // Acciones del servicio
        const val ACTION_SHOW_BUBBLE = "ACTION_SHOW_BUBBLE"   // Solo mostrar burbuja (sin tracking)
        const val ACTION_START = "ACTION_START"                // Iniciar tracking GPS
        const val ACTION_STOP = "ACTION_STOP"                  // Detener tracking GPS
        const val ACTION_PAUSE = "ACTION_PAUSE"                // Pausar tracking GPS
        const val ACTION_DESTROY = "ACTION_DESTROY"            // Destruir servicio y burbuja

        const val EXTRA_PROTO_GOAL = "extra_proto_goal"
        const val EXTRA_PROTO_FUEL = "extra_proto_fuel"
        const val ACTION_CONFIRM_STOP = "ACTION_CONFIRM_STOP"
        const val ACTION_CANCEL_STOP = "ACTION_CANCEL_STOP"

        private val _distanceKm = MutableStateFlow(0.0)
        val distanceKm: StateFlow<Double> = _distanceKm

        private val _isTracking = MutableStateFlow(false)
        val isTracking: StateFlow<Boolean> = _isTracking

        // Indica si el servicio está corriendo (burbuja visible)
        private val _isServiceRunning = MutableStateFlow(false)
        val isServiceRunning: StateFlow<Boolean> = _isServiceRunning

        // --- Datos Proto extraídos de createNotification() para ProtoBubbleStats ---
        private val _protoGoal = MutableStateFlow(0.0)
        val protoGoal: StateFlow<Double> = _protoGoal

        private val _protoMissing = MutableStateFlow(0.0)
        val protoMissing: StateFlow<Double> = _protoMissing

        private val _protoRangeKm = MutableStateFlow(0.0)
        val protoRangeKm: StateFlow<Double> = _protoRangeKm

        private val _protoFuelAlert = MutableStateFlow(false)
        val protoFuelAlert: StateFlow<Boolean> = _protoFuelAlert
    }

    private val _cachedAppMode = kotlinx.coroutines.flow.MutableStateFlow("NORMAL")
    private val _activeSessionMode = kotlinx.coroutines.flow.MutableStateFlow<String?>(null)
    private var cachedFuelPrice: Double = 1000.0
    private var cachedVehicleEfficiency: Double = 12.0
    private var cachedMinReserveKm: Double = 10.0
    private var cachedProtoGoal: Double = 0.0
    private val _cachedProtoEntries = MutableStateFlow<List<istudio.cl.regkm.data.ProtoEntry>>(emptyList())

    // --- Estado de ciclo de vida de sesión (3 condiciones secuenciales) ---
    // Condición 1: Stop presionado, cierre en proceso. NO la verifica startTracking.
    private var isClosingSession: Boolean = false
    // Condición 3: El guardado en DB completó exitosamente. SOLO esto verifica startTracking.
    // Se crea al final del proceso de guardado (Condición 2), nunca antes.
    private var sessionSaveDone: Boolean = false

    // Color flows (reactive for Compose)
    private val _colorNormalPrimary = MutableStateFlow(SettingsDataStore.DEFAULT_COLOR_NORMAL_PRIMARY)
    private val _colorNormalBackground = MutableStateFlow(SettingsDataStore.DEFAULT_COLOR_NORMAL_BACKGROUND)
    private val _colorNormalAccent = MutableStateFlow(SettingsDataStore.DEFAULT_COLOR_NORMAL_ACCENT)
    private val _colorProtoPrimary = MutableStateFlow(SettingsDataStore.DEFAULT_COLOR_PROTO_PRIMARY)
    private val _colorProtoBackground = MutableStateFlow(SettingsDataStore.DEFAULT_COLOR_PROTO_BACKGROUND)
    private val _colorProtoText = MutableStateFlow(SettingsDataStore.DEFAULT_COLOR_PROTO_TEXT)

    override fun onCreate() {
        super.onCreate()
        savedStateRegistryController.performRestore(null)
        fusedLocationClient = LocationServices.getFusedLocationProviderClient(this)
        windowManager = getSystemService(WINDOW_SERVICE) as WindowManager
        settingsDataStore = SettingsDataStore(this)
        val db = AppDatabase.getDatabase(this)
        stopNodeRepository = StopNodeRepository(this, db.stopNodeDao())
        
        lifecycleScope.launch {
            stopNodeRepository.loadAndInsertStopNodes()
        }

        lifecycleScope.launch { settingsDataStore.appMode.collect { _cachedAppMode.value = it; updateNotification() } }
        lifecycleScope.launch { settingsDataStore.fuelPrice.collect { cachedFuelPrice = it; updateNotification() } }
        lifecycleScope.launch { settingsDataStore.vehicleEfficiency.collect { cachedVehicleEfficiency = it; updateNotification() } }
        lifecycleScope.launch { settingsDataStore.protoMinReserveKm.collect { cachedMinReserveKm = it; updateNotification() } }
        // Color collectors
        lifecycleScope.launch { settingsDataStore.colorNormalPrimary.collect { _colorNormalPrimary.value = it } }
        lifecycleScope.launch { settingsDataStore.colorNormalBackground.collect { _colorNormalBackground.value = it } }
        lifecycleScope.launch { settingsDataStore.colorNormalAccent.collect { _colorNormalAccent.value = it } }
        lifecycleScope.launch { settingsDataStore.colorProtoPrimary.collect { _colorProtoPrimary.value = it } }
        lifecycleScope.launch { settingsDataStore.colorProtoBackground.collect { _colorProtoBackground.value = it } }
        lifecycleScope.launch { settingsDataStore.colorProtoText.collect { _colorProtoText.value = it } }
        
        lifecycleScope.launch {
            db.sessionDao().getActiveSessionFlow().collect { session ->
                _activeSessionMode.value = session?.mode
                cachedProtoGoal = session?.protoGoal ?: 0.0
                if (session == null) {
                    _cachedProtoEntries.value = emptyList()
                    updateNotification()
                }
            }
        }
        lifecycleScope.launch {
            db.sessionDao().getActiveSessionFlow()
                .flatMapLatest { session ->
                    if (session != null) db.sessionDao().getProtoEntriesForSessionFlow(session.id)
                    else flowOf(emptyList())
                }
                .collect { entries ->
                    _cachedProtoEntries.value = entries
                    updateNotification()
                }
        }
        
        _isServiceRunning.value = true
    }

    fun addProtoEntry(type: String, amount: Double) {
        lifecycleScope.launch {
            val dao = AppDatabase.getDatabase(this@TrackingService).sessionDao()
            dao.getActiveSession()?.let { session ->
                dao.insertProtoEntry(istudio.cl.regkm.data.ProtoEntry(
                    sessionId = session.id,
                    type = type,
                    amount = amount,
                    timestamp = System.currentTimeMillis()
                ))
            }
        }
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        intent?.let {
            when (it.action) {
                ACTION_SHOW_BUBBLE -> showBubble()
                ACTION_START -> {
                    val protoGoal = it.getDoubleExtra(EXTRA_PROTO_GOAL, -1.0)
                    val protoFuel = it.getDoubleExtra(EXTRA_PROTO_FUEL, -1.0)
                    startTracking(
                        protoGoal = if (protoGoal >= 0) protoGoal else null,
                        protoFuel = if (protoFuel >= 0) protoFuel else null
                    )
                }
                ACTION_STOP -> stopTracking()
                ACTION_PAUSE -> pauseTracking()
                ACTION_DESTROY -> destroyService()
                ACTION_CONFIRM_STOP -> showStopConfirmationNotification()
                ACTION_CANCEL_STOP -> updateNotification()
            }
        }
        return super.onStartCommand(intent, flags, startId)
    }

    /**
     * Muestra la burbuja como foreground service sin iniciar tracking GPS.
     * La burbuja es la interfaz principal de la app.
     */
    private fun showBubble() {
        startForeground(NOTIFICATION_ID, createNotification())
        showOverlay()
    }

    @SuppressLint("MissingPermission")
    private fun startTracking(protoGoal: Double? = null, protoFuel: Double? = null) {
        if (_isTracking.value) return

        _isTracking.value = true
        updateNotification()

        // If resuming from pause, accumulate the pause duration
        if (pauseStartTime != null) {
            val pauseDuration = System.currentTimeMillis() - pauseStartTime!!
            pauseStartTime = null
            lifecycleScope.launch {
                val dao = AppDatabase.getDatabase(this@TrackingService).sessionDao()
                dao.getActiveSession()?.let { session ->
                    dao.updateSession(session.copy(
                        pausedDurationMs = session.pausedDurationMs + pauseDuration
                    ))
                }
            }
        }

        val locationRequest = LocationRequest.Builder(Priority.PRIORITY_HIGH_ACCURACY, 5000L)
            .setMinUpdateIntervalMillis(2000L)
            .build()

        fusedLocationClient.requestLocationUpdates(
            locationRequest,
            locationCallback,
            Looper.getMainLooper()
        )

        lifecycleScope.launch {
            val dao = AppDatabase.getDatabase(this@TrackingService).sessionDao()
            // Condición 3: si el guardado previo completó (sessionSaveDone = true),
            // NO consultamos la DB — sabemos con certeza que no hay sesión activa.
            // Si sessionSaveDone = false, consultamos la DB normalmente (caso pausa/reanuda).
            val saveDone = sessionSaveDone
            sessionSaveDone = false  // consumir la condición
            val activeSession = if (!saveDone) dao.getActiveSession() else null
            if (activeSession == null) {
                val mode = settingsDataStore.appMode.first()
                val sessionId = dao.insertSession(Session(startTime = System.currentTimeMillis(), isActive = true, mode = mode))
                _distanceKm.value = 0.0
                // Fuga 1 fix: write proto data AFTER session exists, sequentially
                if (protoGoal != null && protoFuel != null && mode == "PROTO") {
                    val newSession = dao.getSessionById(sessionId)
                    if (newSession != null) {
                        dao.updateSession(newSession.copy(protoGoal = protoGoal))
                        dao.insertProtoEntry(istudio.cl.regkm.data.ProtoEntry(
                            sessionId = sessionId,
                            type = "BENCINA",
                            amount = protoFuel,
                            timestamp = System.currentTimeMillis(),
                            isInitialFuel = true
                        ))
                    }
                }
            } else {
                _distanceKm.value = activeSession.distanceKm
            }
        }
    }

    private fun pauseTracking() {
        if (!_isTracking.value) return
        _isTracking.value = false
        pauseStartTime = System.currentTimeMillis()
        fusedLocationClient.removeLocationUpdates(locationCallback)
        lastLocation = null

        lifecycleScope.launch {
            val dao = AppDatabase.getDatabase(this@TrackingService).sessionDao()
            dao.getActiveSession()?.let {
                dao.updateSession(it.copy(distanceKm = _distanceKm.value))
            }
            finalizeCurrentStopEvent()
        }
        updateNotification()
    }

    /**
     * Detiene el tracking GPS y guarda la sesión.
     * La burbuja sigue visible — solo se detiene el GPS.
     */
    private fun stopTracking() {
        if (!_isTracking.value && pauseStartTime == null) return
        _isTracking.value = false
        fusedLocationClient.removeLocationUpdates(locationCallback)
        lastLocation = null
        // Condición 1: marcar que hay un cierre en proceso.
        // startTracking() NO verifica esta variable directamente.
        isClosingSession = true

        lifecycleScope.launch {
            val dao = AppDatabase.getDatabase(this@TrackingService).sessionDao()

            finalizeCurrentStopEvent()
            finalizeCurrentCongestionSegment()

            val finalPauseDuration = if (pauseStartTime != null) {
                System.currentTimeMillis() - pauseStartTime!!
            } else 0L
            pauseStartTime = null

            // Condición 2: guardado real en DB
            dao.getActiveSession()?.let {
                dao.updateSession(it.copy(
                    endTime = System.currentTimeMillis(),
                    isActive = false,
                    distanceKm = _distanceKm.value,
                    pausedDurationMs = it.pausedDurationMs + finalPauseDuration
                ))
            }
            _distanceKm.value = 0.0

            stoppedSince = null
            currentStopEvent = null
            recentSpeeds.clear()
            congestionStartTime = null
            congestionMicroStops = 0

            // Condición 3: el guardado completó. A partir de aquí startTracking()
            // sabrá con certeza que no hay sesión activa y creará una nueva.
            isClosingSession = false
            sessionSaveDone = true
        }
        updateNotification()
    }

    /**
     * Destruye el servicio completamente: detiene tracking + quita burbuja.
     */
    private fun destroyService() {
        if (_isTracking.value || pauseStartTime != null) {
            stopTracking()
        }
        hideOverlay()
        _isServiceRunning.value = false
        stopForeground(STOP_FOREGROUND_REMOVE)
        stopSelf()
    }

    private val locationCallback = object : LocationCallback() {
        override fun onLocationResult(result: LocationResult) {
            super.onLocationResult(result)
            if (!_isTracking.value) return

            for (location in result.locations) {
                updateDistance(location)
                detectStops(location)
                detectCongestion(location)
            }
        }
    }

    private fun updateDistance(location: Location) {
        lastLocation?.let {
            val distance = it.distanceTo(location)
            _distanceKm.value += distance / 1000.0
        }
        lastLocation = location
        updateNotification()
    }

    /**
     * Detect stops: when speed ≈ 0 for longer than the configured threshold.
     */
    private fun detectStops(location: Location) {
        val speedMs = if (location.hasSpeed()) location.speed else 0f
        val isStationary = speedMs < 0.5f

        lifecycleScope.launch {
            val threshold = try {
                settingsDataStore.stopThreshold.first()
            } catch (_: Exception) {
                SettingsDataStore.DEFAULT_STOP_THRESHOLD
            }
            val thresholdMs = threshold * 1000L

            if (isStationary) {
                if (stoppedSince == null) {
                    stoppedSince = System.currentTimeMillis()
                }

                val stoppedDuration = System.currentTimeMillis() - (stoppedSince ?: System.currentTimeMillis())

                if (stoppedDuration >= thresholdMs && currentStopEvent == null) {
                    val dao = AppDatabase.getDatabase(this@TrackingService).sessionDao()
                    val activeSession = dao.getActiveSession()
                    if (activeSession != null) {
                        // NEW: Lookup StopNode by proximity
                        val nearestNode = stopNodeRepository.findNearestNode(
                            location.latitude, 
                            location.longitude
                        )
                        val type = nearestNode?.type ?: if (stoppedDuration >= thresholdMs * 2) "PARADA_X" else "SEMAFORO"
                        
                        val stopEvent = StopEvent(
                            sessionId = activeSession.id,
                            startTime = stoppedSince!!,
                            type = type,
                            lat = location.latitude,
                            lng = location.longitude
                        )
                        val id = dao.insertStopEvent(stopEvent)
                        currentStopEvent = stopEvent.copy(id = id)
                    }
                } else if (currentStopEvent != null) {
                    // Update type if nearest node found
                    val nearestNode = stopNodeRepository.findNearestNode(
                        location.latitude, 
                        location.longitude
                    )
                    val newType = nearestNode?.type ?: if (stoppedDuration >= thresholdMs * 2) "PARADA_X" else "SEMAFORO"
                    if (currentStopEvent!!.type != newType) {
                        val dao = AppDatabase.getDatabase(this@TrackingService).sessionDao()
                        val updated = currentStopEvent!!.copy(
                            type = newType,
                            lat = location.latitude,
                            lng = location.longitude
                        )
                        dao.updateStopEvent(updated)
                        currentStopEvent = updated
                    }
                }
            } else {
                finalizeCurrentStopEvent()
                stoppedSince = null
            }
        }
    }

    private suspend fun finalizeCurrentStopEvent() {
        currentStopEvent?.let { stop ->
            val dao = AppDatabase.getDatabase(this@TrackingService).sessionDao()
            dao.updateStopEvent(stop.copy(endTime = System.currentTimeMillis()))
            currentStopEvent = null
        }
    }

    /**
     * Detect congestion: sustained low speed with micro-stops.
     */
    private fun detectCongestion(location: Location) {
        val speedMs = if (location.hasSpeed()) location.speed else 0f
        val speedKmh = speedMs * 3.6
        val now = System.currentTimeMillis()

        val sample = SpeedSample(speedKmh, now, _distanceKm.value)
        recentSpeeds.add(sample)

        val cutoff = now - 60_000L
        recentSpeeds.removeAll { it.timestamp < cutoff }

        val isMicroStop = speedKmh < 2.0
        val isSlowTraffic = speedKmh < CONGESTION_SPEED_THRESHOLD

        if (isSlowTraffic) {
            if (congestionStartTime == null) {
                congestionStartTime = now
                congestionStartDistanceKm = _distanceKm.value
                congestionMicroStops = 0
            }
            if (isMicroStop) {
                congestionMicroStops++
            }
        } else {
            lifecycleScope.launch {
                finalizeCurrentCongestionSegment()
            }
        }
    }

    private suspend fun finalizeCurrentCongestionSegment() {
        val startTime = congestionStartTime ?: return
        val now = System.currentTimeMillis()
        val duration = now - startTime

        if (duration >= CONGESTION_MIN_DURATION_MS) {
            val dao = AppDatabase.getDatabase(this@TrackingService).sessionDao()
            val activeSession = dao.getActiveSession()
            if (activeSession != null) {
                val distanceInSegment = _distanceKm.value - congestionStartDistanceKm
                val avgSpeed = if (duration > 0) {
                    (distanceInSegment / (duration / 3_600_000.0))
                } else 0.0

                dao.insertCongestionSegment(
                    CongestionSegment(
                        sessionId = activeSession.id,
                        distanceKm = distanceInSegment,
                        durationMs = duration,
                        microStops = congestionMicroStops,
                        avgSpeedKmh = avgSpeed
                    )
                )
            }
        }

        congestionStartTime = null
        congestionMicroStops = 0
        congestionStartDistanceKm = 0.0
    }

    // ==================== OVERLAY / BUBBLE ====================

    private fun showOverlay() {
        if (overlayView != null) return

        val params = WindowManager.LayoutParams(
            WindowManager.LayoutParams.WRAP_CONTENT,
            WindowManager.LayoutParams.WRAP_CONTENT,
            WindowManager.LayoutParams.TYPE_APPLICATION_OVERLAY,
            WindowManager.LayoutParams.FLAG_NOT_FOCUSABLE,
            PixelFormat.TRANSLUCENT
        ).apply {
            gravity = Gravity.TOP or Gravity.START
            x = 100
            y = 100
        }

        val composeView = ComposeView(this).apply {
            setViewTreeLifecycleOwner(this@TrackingService)
            setViewTreeViewModelStoreOwner(this@TrackingService)
            setViewTreeSavedStateRegistryOwner(this@TrackingService)
            setContent {
                val settingsMode by _cachedAppMode.collectAsState()
                val sessionMode by _activeSessionMode.collectAsState()
                val effectiveMode = sessionMode ?: settingsMode

                // Normal colors
                val cNP by _colorNormalPrimary.collectAsState()
                val cNB by _colorNormalBackground.collectAsState()
                val cNA by _colorNormalAccent.collectAsState()
                // Proto colors
                val cPP by _colorProtoPrimary.collectAsState()
                val cPBg by _colorProtoBackground.collectAsState()
                val cPT by _colorProtoText.collectAsState()

                val protoPalette = istudio.cl.regkm.ui.theme.AppColors.buildProtoColorPalette(
                    primary = androidx.compose.ui.graphics.Color(cPP.toInt()),
                    background = androidx.compose.ui.graphics.Color(cPBg.toInt()),
                    text = androidx.compose.ui.graphics.Color(cPT.toInt())
                )

                RegKmTheme(
                    normalPrimary = androidx.compose.ui.graphics.Color(cNP.toInt()),
                    normalBackground = androidx.compose.ui.graphics.Color(cNB.toInt()),
                    normalAccent = androidx.compose.ui.graphics.Color(cNA.toInt())
                ) {
                    BubbleContent(
                        appMode = effectiveMode,
                        hasActiveSession = sessionMode != null,
                        onDrag = { dx, dy ->
                            params.x += dx.toInt()
                            params.y += dy.toInt()
                            windowManager.updateViewLayout(this@apply, params)
                        },
                        onPlay = { goal, fuel ->
                            if (goal != null && fuel != null) {
                                val intent = Intent(this@TrackingService, TrackingService::class.java).apply {
                                    action = ACTION_START
                                    putExtra(EXTRA_PROTO_GOAL, goal)
                                    putExtra(EXTRA_PROTO_FUEL, fuel)
                                }
                                startService(intent)
                            } else {
                                startTracking()
                            }
                        },
                        onPause = { pauseTracking() },
                        onStop = { stopTracking() },
                        onLongPress = {
                            val intent = Intent(this@TrackingService, MainActivity::class.java).apply {
                                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_REORDER_TO_FRONT)
                                putExtra(MainActivity.EXTRA_FROM_BUBBLE, true)
                            }
                            startActivity(intent)
                        },
                        onAddProtoEntry = { type, amount -> addProtoEntry(type, amount) },
                        cachedFuelPrice = cachedFuelPrice,
                        cachedVehicleEfficiency = cachedVehicleEfficiency,
                        cachedMinReserveKm = cachedMinReserveKm,
                        protoEntriesFlow = _cachedProtoEntries,
                        protoPalette = protoPalette
                    )
                }
            }
        }

        overlayView = composeView
        windowManager.addView(composeView, params)
    }

    private fun hideOverlay() {
        overlayView?.let {
            if (it.isAttachedToWindow) {
                windowManager.removeView(it)
            }
            overlayView = null
        }
    }

    // ==================== NOTIFICATION ====================

    private fun createNotification(): Notification {
        val channelId = createNotificationChannel()

        val intent = Intent(this, MainActivity::class.java).apply {
            putExtra(MainActivity.EXTRA_FROM_BUBBLE, true)
        }
        val pendingIntent = PendingIntent.getActivity(
            this, 0, intent,
            PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE
        )

        val baseText = if (_isTracking.value) {
            "Tracking: ${String.format(Locale.getDefault(), "%.2f", _distanceKm.value)} km"
        } else if (pauseStartTime != null) {
            "Pausado: ${String.format(Locale.getDefault(), "%.2f", _distanceKm.value)} km"
        } else {
            "Listo para registrar"
        }

        val builder = NotificationCompat.Builder(this, channelId)
            .setSmallIcon(R.drawable.ic_launcher_foreground)
            .setContentIntent(pendingIntent)
            .setOngoing(true)

        val effectiveMode = _activeSessionMode.value ?: _cachedAppMode.value
        
        if (effectiveMode == "PROTO") {
            val incomes = _cachedProtoEntries.value.filter { it.type == "INGRESO" }.sumOf { it.amount }
            val expenses = _cachedProtoEntries.value.filter { it.type == "GASTO" }.sumOf { it.amount }
            val nonInitialFuelLiters = _cachedProtoEntries.value
                .filter { it.type == "BENCINA" && !it.isInitialFuel }
                .sumOf { it.amount }
            val extraFuelCost = nonInitialFuelLiters * cachedFuelPrice
            
            // Reserva obligatoria
            val reserveFuelLiters = if (cachedVehicleEfficiency > 0) cachedMinReserveKm / cachedVehicleEfficiency else 0.0
            val reserveFuelCost = reserveFuelLiters * cachedFuelPrice
            
            // Fórmula completa: Gastos son costos que deben recuperarse igual que la bencina extra
            val missing = cachedProtoGoal - incomes + extraFuelCost + reserveFuelCost + expenses
            
            // Cálculo de bencina actual
            val totalFuelLiters = _cachedProtoEntries.value
                .filter { it.type == "BENCINA" }
                .sumOf { it.amount }
            val usedFuel = if (cachedVehicleEfficiency > 0) _distanceKm.value / cachedVehicleEfficiency else 0.0
            val currentFuel = totalFuelLiters - usedFuel
            val currentRangeKm = if (cachedVehicleEfficiency > 0) currentFuel * cachedVehicleEfficiency else 0.0
            
            val fuelAlert = if (currentRangeKm < cachedMinReserveKm && _isTracking.value) {
                "\n⚠️ Bencina baja: ${String.format(Locale.getDefault(), "%.1f", currentRangeKm)} km restantes (mín: ${cachedMinReserveKm.toInt()})"
            } else ""

            // Extraer valores al companion para que ProtoBubbleStats los lea en tiempo real
            _protoGoal.value      = cachedProtoGoal
            _protoMissing.value   = missing
            _protoRangeKm.value   = currentRangeKm
            _protoFuelAlert.value = currentRangeKm < cachedMinReserveKm && _isTracking.value
            
            val statusText = "Falta: \$${String.format(Locale.getDefault(), "%,.0f", missing)} | KM: ${String.format(Locale.getDefault(), "%.2f", _distanceKm.value)}$fuelAlert"
            builder.setContentTitle("RegKm (Proto) - Meta: \$${String.format(Locale.getDefault(), "%,.0f", cachedProtoGoal)}")
            builder.setContentText(statusText)
            builder.setStyle(NotificationCompat.BigTextStyle().bigText(statusText))

            // Botón "Detener" en la notificación
            val stopIntent = Intent(this, TrackingService::class.java).apply { action = ACTION_CONFIRM_STOP }
            val stopPending = PendingIntent.getService(this, 100, stopIntent, PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE)
            builder.addAction(R.drawable.ic_launcher_foreground, "Detener", stopPending)
        } else {
            builder.setContentTitle("RegKm")
            builder.setContentText(baseText)
        }

        return builder.build()
    }

    private fun updateNotification() {
        val notificationManager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        notificationManager.notify(NOTIFICATION_ID, createNotification())
    }

    private fun showStopConfirmationNotification() {
        val channelId = createNotificationChannel()
        val yesIntent = Intent(this, TrackingService::class.java).apply { action = ACTION_STOP }
        val noIntent = Intent(this, TrackingService::class.java).apply { action = ACTION_CANCEL_STOP }
        val yesPending = PendingIntent.getService(this, 101, yesIntent, PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE)
        val noPending = PendingIntent.getService(this, 102, noIntent, PendingIntent.FLAG_UPDATE_CURRENT or PendingIntent.FLAG_IMMUTABLE)

        val notification = NotificationCompat.Builder(this, channelId)
            .setSmallIcon(R.drawable.ic_launcher_foreground)
            .setContentTitle("¿Detener sesión actual?")
            .setContentText("Esta acción cerrará la sesión y guardará los datos.")
            .setOngoing(true)
            .addAction(R.drawable.ic_launcher_foreground, "Sí", yesPending)
            .addAction(R.drawable.ic_launcher_foreground, "No", noPending)
            .build()

        val notificationManager = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        notificationManager.notify(NOTIFICATION_ID, notification)
    }

    private fun createNotificationChannel(): String {
        val channelId = NOTIFICATION_CHANNEL_ID
        val channel = NotificationChannel(
            channelId,
            "RegKm Tracking",
            NotificationManager.IMPORTANCE_LOW
        )
        val service = getSystemService(Context.NOTIFICATION_SERVICE) as NotificationManager
        service.createNotificationChannel(channel)
        return channelId
    }

    override fun onDestroy() {
        super.onDestroy()
        _isServiceRunning.value = false
        hideOverlay()
    }
}

// ==================== BUBBLE COMPOSABLE ====================

enum class BubbleProtoState {
    IDLE,
    EXPANDED,
    ADD_DATA_MENU,
    ASK_INITIAL_FUEL,
    ASK_GOAL,
    ASK_ENTRY_AMOUNT,
    ASK_ROUTE_KM,
    SHOW_ROUTE_ALERT,
    EDIT_DESIGN
}

@Composable
fun NumericKeypad(
    onComplete: (Double) -> Unit,
    palette: istudio.cl.regkm.ui.theme.AppColors.ProtoColorPalette? = null,
    buttonSize: Float = 56f,
    okHeight: Float = 48f,
    fontSize: Float = 20f,
    okFontSize: Float = 18f,
    spacing: Float = 4f
) {
    val bgButton = palette?.keypadButtonBg ?: androidx.compose.ui.graphics.Color(0xFF4E342E)
    val bgOk = palette?.keypadOkBg ?: androidx.compose.ui.graphics.Color(0xFFE65100)
    val bgDelete = palette?.keypadDeleteBg ?: androidx.compose.ui.graphics.Color(0xFF6D1B1B)
    val textColor = palette?.keypadButtonText ?: androidx.compose.ui.graphics.Color(0xFFFFF8E1)
    val okTextColor = palette?.keypadOkText ?: androidx.compose.ui.graphics.Color(0xFF1B0E00)
    val displayColor = palette?.keypadDisplay ?: androidx.compose.ui.graphics.Color(0xFFFFFFFF)

    var textValue by remember { mutableStateOf("") }
    Column(modifier = Modifier.padding(top = 8.dp), verticalArrangement = Arrangement.spacedBy(spacing.dp)) {
        Text(
            text = textValue.ifEmpty { "0" },
            style = MaterialTheme.typography.titleLarge,
            color = displayColor,
            modifier = Modifier.padding(bottom = 8.dp)
        )
        val rows = listOf(
            listOf("7", "8", "9"),
            listOf("4", "5", "6"),
            listOf("1", "2", "3"),
            listOf(".", "0", "⌫"),
            listOf("OK")
        )
        for (row in rows) {
            Row(horizontalArrangement = Arrangement.spacedBy(spacing.dp)) {
                for (key in row) {
                    val btnColor = when (key) {
                        "OK" -> bgOk
                        "⌫" -> bgDelete
                        else -> bgButton
                    }
                    val btnTextColor = if (key == "OK") okTextColor else textColor
                    androidx.compose.material3.Button(
                        onClick = {
                            when (key) {
                                "OK" -> onComplete(textValue.toDoubleOrNull() ?: 0.0)
                                "⌫" -> if (textValue.isNotEmpty()) textValue = textValue.dropLast(1)
                                "." -> if (!textValue.contains(".")) textValue += key
                                else -> textValue += key
                            }
                        },
                        modifier = if (key == "OK") Modifier.fillMaxWidth().height(okHeight.dp) else Modifier.size(buttonSize.dp),
                        contentPadding = androidx.compose.foundation.layout.PaddingValues(0.dp),
                        colors = androidx.compose.material3.ButtonDefaults.buttonColors(
                            containerColor = btnColor,
                            contentColor = btnTextColor
                        )
                    ) {
                        Text(key, fontSize = (if (key == "OK") okFontSize else fontSize).sp, fontWeight = if (key == "OK") FontWeight.Bold else FontWeight.Normal, color = btnTextColor)
                    }
                }
            }
        }
    }
}

@Composable
fun BubblePreview(
    collapsedSize: Float,
    expandedPadding: Float,
    expandedSpacing: Float,
    expandedCornerRadius: Float,
    progressBarHeight: Float,
    plusButtonSize: Float,
    playButtonSize: Float,
    playIconSize: Float,
    textFontSize: Float,
    collapsedIconSize: Float,
    collapsedTextSize: Float,
    expandedWidth: Float,
    tonalElevation: Float,
    shadowElevation: Float,
    bubbleAlpha: Float,
    innerSpacing: Float,
    alertFontSize: Float,
    plusTextSize: Float,
    goalTextSize: Float,
    collapsedReserveTextSize: Float,
    textAlpha: Float,
    progressBarCornerRadius: Float,
    protoPalette: istudio.cl.regkm.ui.theme.AppColors.ProtoColorPalette?,
    protoTextColor: androidx.compose.ui.graphics.Color
) {
    val barFillColor = protoPalette?.keypadOkBg ?: MaterialTheme.colorScheme.primary
    val barTrackColor = protoPalette?.keypadButtonBg ?: MaterialTheme.colorScheme.surfaceVariant
    val bubbleColor = protoPalette?.bubbleBackground ?: MaterialTheme.colorScheme.primaryContainer

    Column(
        modifier = Modifier.fillMaxWidth().padding(8.dp),
        horizontalAlignment = Alignment.CenterHorizontally,
        verticalArrangement = Arrangement.spacedBy(16.dp)
    ) {
        Text("Vista Previa", fontWeight = FontWeight.Bold, color = protoTextColor)
        
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.SpaceEvenly,
            verticalAlignment = Alignment.CenterVertically
        ) {
            // Preview Collapsed
            Surface(
                modifier = Modifier.size(collapsedSize.dp),
                shape = CircleShape,
                color = bubbleColor.copy(alpha = bubbleAlpha),
                tonalElevation = tonalElevation.dp,
                shadowElevation = shadowElevation.dp
            ) {
                Box(modifier = Modifier.size(collapsedSize.dp)) {
                    Canvas(modifier = Modifier.size(collapsedSize.dp)) {
                        drawArc(color = barFillColor, startAngle = -90f, sweepAngle = 180f, useCenter = true)
                    }
                    Column(
                        modifier = Modifier.size(collapsedSize.dp),
                        horizontalAlignment = Alignment.CenterHorizontally,
                        verticalArrangement = Arrangement.Center
                    ) {
                        Text("1.2", fontSize = collapsedTextSize.sp, color = androidx.compose.ui.graphics.Color.White)
                        Icon(Icons.Default.MyLocation, null, tint = androidx.compose.ui.graphics.Color.White.copy(alpha = 0.8f), modifier = Modifier.size(collapsedIconSize.dp))
                        Text("10 km", fontSize = collapsedReserveTextSize.sp, color = androidx.compose.ui.graphics.Color.White.copy(alpha = textAlpha))
                    }
                }
            }

            // Preview Expanded (Mini)
            Surface(
                modifier = Modifier.clip(RoundedCornerShape(expandedCornerRadius.dp)),
                color = bubbleColor.copy(alpha = bubbleAlpha),
                tonalElevation = tonalElevation.dp,
                shadowElevation = shadowElevation.dp
            ) {
                Column(
                    modifier = Modifier
                        .width(expandedWidth.dp)
                        .padding(expandedPadding.dp),
                    verticalArrangement = Arrangement.spacedBy(expandedSpacing.dp)
                ) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Surface(modifier = Modifier.size(plusButtonSize.dp), shape = CircleShape, color = barFillColor) {
                            Box(contentAlignment = Alignment.Center) { Text("+", color = androidx.compose.ui.graphics.Color.White, fontSize = plusTextSize.sp) }
                        }
                        Text("$15K", fontSize = goalTextSize.sp, color = protoTextColor.copy(alpha = textAlpha))
                    }
                    Box(modifier = Modifier.fillMaxWidth().height(progressBarHeight.dp).clip(RoundedCornerShape(progressBarCornerRadius.dp)).background(barTrackColor)) {
                        Box(modifier = Modifier.fillMaxHeight().fillMaxWidth(0.5f).clip(RoundedCornerShape(progressBarCornerRadius.dp)).background(barFillColor))
                        Text("$7K", fontSize = textFontSize.sp, color = androidx.compose.ui.graphics.Color.White, modifier = Modifier.align(Alignment.Center))
                    }
                    Row(modifier = Modifier.fillMaxWidth(), horizontalArrangement = Arrangement.SpaceBetween) {
                        Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(innerSpacing.dp)) {
                            Text("⚠️", fontSize = alertFontSize.sp)
                            Text("10 km", fontSize = textFontSize.sp, color = protoTextColor.copy(alpha = textAlpha))
                        }
                        Text("1.2 km", fontSize = textFontSize.sp, color = protoTextColor.copy(alpha = textAlpha))
                    }
                }
            }
        }
    }
}

@Composable
fun BubbleContent(
    appMode: String,
    hasActiveSession: Boolean,
    onDrag: (Float, Float) -> Unit,
    onPlay: (Double?, Double?) -> Unit,
    onPause: () -> Unit,
    onStop: () -> Unit,
    onLongPress: () -> Unit,
    onAddProtoEntry: (String, Double) -> Unit,
    cachedFuelPrice: Double = 1000.0,
    cachedVehicleEfficiency: Double = 12.0,
    cachedMinReserveKm: Double = 10.0,
    protoEntriesFlow: StateFlow<List<istudio.cl.regkm.data.ProtoEntry>> = MutableStateFlow(emptyList()),
    protoPalette: istudio.cl.regkm.ui.theme.AppColors.ProtoColorPalette? = null
) {
    val isTracking by TrackingService.isTracking.collectAsState()
    val distance by TrackingService.distanceKm.collectAsState()
    val cachedProtoEntries by protoEntriesFlow.collectAsState()
    var isExpanded by remember { mutableStateOf(false) }

    val scope = rememberCoroutineScope()
    var longPressJob by remember { mutableStateOf<Job?>(null) }

    var protoState by remember { mutableStateOf(BubbleProtoState.IDLE) }
    var initialFuelBuffer by remember { mutableStateOf(0.0) }
    var entryTypeBuffer by remember { mutableStateOf("") }
    var routeAlertMessage by remember { mutableStateOf("") }

    var collapsedSize by remember { mutableStateOf(64f) }
    var expandedPadding by remember { mutableStateOf(12f) }
    var expandedSpacing by remember { mutableStateOf(6f) }
    var expandedCornerRadius by remember { mutableStateOf(16f) }
    var progressBarHeight by remember { mutableStateOf(20f) }

    var plusButtonSize by remember { mutableStateOf(32f) }
    var playButtonSize by remember { mutableStateOf(36f) }
    var playIconSize by remember { mutableStateOf(20f) }
    var textFontSize by remember { mutableStateOf(10f) }
    var collapsedIconSize by remember { mutableStateOf(14f) }
    var collapsedTextSize by remember { mutableStateOf(9f) }

    var expandedWidth by remember { mutableStateOf(120f) }
    var tonalElevation by remember { mutableStateOf(8f) }
    var shadowElevation by remember { mutableStateOf(8f) }
    var bubbleAlpha by remember { mutableStateOf(0.95f) }

    var keypadButtonSize by remember { mutableStateOf(56f) }
    var keypadOkHeight by remember { mutableStateOf(48f) }
    var keypadFontSize by remember { mutableStateOf(20f) }
    var keypadOkFontSize by remember { mutableStateOf(18f) }
    var keypadSpacing by remember { mutableStateOf(4f) }
    var containerPadding by remember { mutableStateOf(16f) }
    var containerSpacing by remember { mutableStateOf(8f) }

    var innerSpacing by remember { mutableStateOf(2f) }
    var alertFontSize by remember { mutableStateOf(10f) }

    var plusTextSize by remember { mutableStateOf(18f) }
    var goalTextSize by remember { mutableStateOf(12f) }
    var collapsedReserveTextSize by remember { mutableStateOf(8f) }
    var textAlpha by remember { mutableStateOf(0.7f) }
    var progressBarCornerRadius by remember { mutableStateOf(10f) }

    val isProto = appMode == "PROTO"
    
    val bubbleColor = if (isProto && protoPalette != null) protoPalette.bubbleBackground else MaterialTheme.colorScheme.primaryContainer.copy(alpha = 0.95f)
    val iconTint = if (isProto && protoPalette != null) protoPalette.iconTint else MaterialTheme.colorScheme.primary
    val protoTextColor = protoPalette?.titleText ?: androidx.compose.ui.graphics.Color(0xFFFFCC80)

    // ==================== MODO PROTO ====================
    if (isProto) {
        Surface(
            modifier = Modifier
                .pointerInput(protoState) {
                    detectDragGestures { change, dragAmount ->
                        change.consume()
                        if (protoState == BubbleProtoState.IDLE) {
                            onDrag(dragAmount.x, dragAmount.y)
                        }
                    }
                }
                .clip(RoundedCornerShape(if (protoState == BubbleProtoState.IDLE) 50.dp else expandedCornerRadius.dp)),
            color = bubbleColor.copy(alpha = bubbleAlpha),
            tonalElevation = tonalElevation.dp,
            shadowElevation = shadowElevation.dp
        ) {
            when (protoState) {
                // --- COLAPSADA: círculo con progreso visual ---
                BubbleProtoState.IDLE -> {
                    val goal by TrackingService.protoGoal.collectAsState()
                    val missing by TrackingService.protoMissing.collectAsState()
                    val rangeKm by TrackingService.protoRangeKm.collectAsState()
                    val fuelAlert by TrackingService.protoFuelAlert.collectAsState()
                    val progress = if (goal > 0) ((goal - missing) / goal).toFloat().coerceIn(0f, 1f) else 0f
                    val barFillColor = protoPalette?.keypadOkBg ?: MaterialTheme.colorScheme.primary
                    val alertColor = androidx.compose.ui.graphics.Color(0xFFFF6B35)

                    Surface(
                        modifier = Modifier
                            .size(collapsedSize.dp)
                            .pointerInput(Unit) {
                                detectTapGestures(
                                    onPress = {
                                        longPressJob = scope.launch { delay(3000L); onLongPress() }
                                        val released = tryAwaitRelease()
                                        longPressJob?.cancel()
                                        if (released) protoState = BubbleProtoState.EXPANDED
                                    }
                                )
                            },
                        shape = CircleShape,
                        color = androidx.compose.ui.graphics.Color.Transparent
                    ) {
                        // Fondo circular con progreso visual
                        Box(modifier = Modifier.size(collapsedSize.dp)) {
                            // Track (fondo)
                            androidx.compose.foundation.Canvas(modifier = Modifier.size(collapsedSize.dp)) {
                                drawArc(
                                    color = barFillColor.copy(alpha = 0.2f),
                                    startAngle = -90f,
                                    sweepAngle = 360f,
                                    useCenter = true
                                )
                            }
                            // Progreso (relleno)
                            androidx.compose.foundation.Canvas(modifier = Modifier.size(collapsedSize.dp)) {
                                drawArc(
                                    color = barFillColor,
                                    startAngle = -90f,
                                    sweepAngle = 360f * progress,
                                    useCenter = true
                                )
                            }
                            // Textos encima
                            Column(
                                modifier = Modifier.size(collapsedSize.dp),
                                horizontalAlignment = Alignment.CenterHorizontally,
                                verticalArrangement = Arrangement.Center
                            ) {
                                // KM recorridos arriba
                                Text(
                                    text = String.format(Locale.getDefault(), "%.1f", distance),
                                    style = MaterialTheme.typography.labelSmall.copy(fontSize = collapsedTextSize.sp),
                                    fontWeight = FontWeight.Bold,
                                    color = androidx.compose.ui.graphics.Color.White
                                )
                                // Ícono central
                                Icon(Icons.Default.MyLocation, contentDescription = null, tint = androidx.compose.ui.graphics.Color.White.copy(alpha = 0.8f), modifier = Modifier.size(collapsedIconSize.dp))
                                // KM autonomía abajo
                                Text(
                                    text = if (fuelAlert) "⚠️${String.format(Locale.getDefault(), "%.0f", rangeKm)}"
                                           else String.format(Locale.getDefault(), "%.0f km", rangeKm),
                                    style = MaterialTheme.typography.labelSmall.copy(fontSize = collapsedReserveTextSize.sp),
                                    color = if (fuelAlert) alertColor else androidx.compose.ui.graphics.Color.White.copy(alpha = textAlpha)
                                )
                            }
                        }
                    }
                }

                // --- EXPANDIDA: barra + meta + "+" + pause/play ---
                BubbleProtoState.EXPANDED -> {
                    val goal by TrackingService.protoGoal.collectAsState()
                    val missing by TrackingService.protoMissing.collectAsState()
                    val rangeKm by TrackingService.protoRangeKm.collectAsState()
                    val fuelAlert by TrackingService.protoFuelAlert.collectAsState()
                    val progress = if (goal > 0) ((goal - missing) / goal).toFloat().coerceIn(0f, 1f) else 0f
                    val barFillColor = protoPalette?.keypadOkBg ?: MaterialTheme.colorScheme.primary
                    val barTrackColor = protoPalette?.keypadButtonBg ?: MaterialTheme.colorScheme.surfaceVariant
                    val alertColor = androidx.compose.ui.graphics.Color(0xFFFF6B35)

                    val goalText = if (goal >= 1000) "\$${(goal / 1000).toInt()}K" else "\$${goal.toInt()}"
                    val missingText = if (missing >= 1000) "\$${kotlin.math.ceil(missing / 1000).toInt()}K" else "\$${kotlin.math.ceil(missing).toInt()}"

                    Column(
                        modifier = Modifier
                            .width(expandedWidth.dp)
                            .padding(expandedPadding.dp),
                        verticalArrangement = Arrangement.spacedBy(expandedSpacing.dp)
                    ) {
                        // Fila superior: "+" izquierda, Meta derecha
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.SpaceBetween,
                            verticalAlignment = Alignment.CenterVertically
                        ) {
                            // Botón "+"
                            Surface(
                                modifier = Modifier
                                    .size(plusButtonSize.dp)
                                    .pointerInput(Unit) {
                                        detectTapGestures(onTap = {
                                            if (!hasActiveSession) {
                                                protoState = BubbleProtoState.ASK_INITIAL_FUEL
                                            } else {
                                                if (isTracking) onPause()
                                                protoState = BubbleProtoState.ADD_DATA_MENU
                                            }
                                        })
                                    },
                                shape = CircleShape,
                                color = barFillColor
                            ) {
                                Box(contentAlignment = Alignment.Center, modifier = Modifier.size(plusButtonSize.dp)) {
                                    Text("+", fontWeight = FontWeight.Bold, color = androidx.compose.ui.graphics.Color.White, fontSize = plusTextSize.sp)
                                }
                            }
                            // Meta
                            Text(
                                text = goalText,
                                style = MaterialTheme.typography.labelMedium.copy(fontSize = goalTextSize.sp),
                                color = protoTextColor.copy(alpha = textAlpha)
                            )
                        }

                        // Barra de progreso con Falta dentro
                        Box(
                            modifier = Modifier
                                .fillMaxWidth()
                                .height(progressBarHeight.dp)
                                .clip(RoundedCornerShape(progressBarCornerRadius.dp))
                                .background(barTrackColor)
                                .pointerInput(Unit) {
                                    detectTapGestures(
                                        onTap = { protoState = BubbleProtoState.IDLE },
                                        onLongPress = { protoState = BubbleProtoState.EDIT_DESIGN }
                                    )
                                }
                        ) {
                            Box(
                                modifier = Modifier
                                    .fillMaxHeight()
                                    .fillMaxWidth(fraction = progress)
                                    .clip(RoundedCornerShape(progressBarCornerRadius.dp))
                                    .background(barFillColor)
                            )
                            Text(
                                text = missingText,
                                style = MaterialTheme.typography.labelSmall.copy(fontSize = textFontSize.sp),
                                fontWeight = FontWeight.Bold,
                                color = androidx.compose.ui.graphics.Color.White,
                                modifier = Modifier.align(Alignment.Center)
                            )
                        }

                        // Fila inferior: km autonomía izq, km recorridos der
                        Row(
                            modifier = Modifier
                                .fillMaxWidth()
                                .pointerInput(Unit) {
                                    detectTapGestures(onTap = { protoState = BubbleProtoState.IDLE })
                                },
                            horizontalArrangement = Arrangement.SpaceBetween
                        ) {
                            // KM autonomía
                            Row(verticalAlignment = Alignment.CenterVertically, horizontalArrangement = Arrangement.spacedBy(innerSpacing.dp)) {
                                if (fuelAlert) {
                                    Text("⚠️", fontSize = alertFontSize.sp)
                                }
                                Text(
                                    text = "${String.format(Locale.getDefault(), "%.1f", rangeKm)} km",
                                    style = MaterialTheme.typography.labelSmall.copy(fontSize = textFontSize.sp),
                                    color = if (fuelAlert) alertColor else protoTextColor.copy(alpha = textAlpha),
                                    fontWeight = if (fuelAlert) FontWeight.Bold else FontWeight.Normal
                                )
                            }
                            // KM recorridos
                            Text(
                                text = "${String.format(Locale.getDefault(), "%.1f", distance)} km",
                                style = MaterialTheme.typography.labelSmall.copy(fontSize = textFontSize.sp),
                                color = protoTextColor.copy(alpha = textAlpha)
                            )
                        }

                        // Botón Pause/Play centrado
                        Row(
                            modifier = Modifier.fillMaxWidth(),
                            horizontalArrangement = Arrangement.Center
                        ) {
                            IconButton(
                                onClick = {
                                    if (!hasActiveSession) {
                                        protoState = BubbleProtoState.ASK_INITIAL_FUEL
                                    } else if (isTracking) {
                                        onPause()
                                        protoState = BubbleProtoState.IDLE
                                    } else {
                                        onPlay(null, null)
                                        protoState = BubbleProtoState.IDLE
                                    }
                                },
                                modifier = Modifier.size(playButtonSize.dp),
                                colors = IconButtonDefaults.iconButtonColors(
                                    containerColor = if (isTracking) MaterialTheme.colorScheme.secondary else MaterialTheme.colorScheme.primary,
                                    contentColor = if (isTracking) MaterialTheme.colorScheme.onSecondary else MaterialTheme.colorScheme.onPrimary
                                )
                            ) {
                                Icon(
                                    if (isTracking) Icons.Default.Pause else Icons.Default.PlayArrow,
                                    contentDescription = if (isTracking) "Pause" else "Play",
                                    modifier = Modifier.size(playIconSize.dp)
                                )
                            }
                        }
                    }
                }

                // --- MENÚ DE DATOS (sin Reanudar) ---
                BubbleProtoState.ADD_DATA_MENU -> {
                    Column(modifier = Modifier.padding(containerPadding.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.spacedBy(containerSpacing.dp)) {
                        Text("Registrar:", fontWeight = FontWeight.Bold, color = protoTextColor, fontSize = textFontSize.sp)
                        Row(horizontalArrangement = Arrangement.spacedBy(containerSpacing.dp)) {
                            androidx.compose.material3.Button(onClick = { entryTypeBuffer = "BENCINA"; protoState = BubbleProtoState.ASK_ENTRY_AMOUNT }) { Text("Bencina", fontSize = textFontSize.sp) }
                            androidx.compose.material3.Button(onClick = { entryTypeBuffer = "INGRESO"; protoState = BubbleProtoState.ASK_ENTRY_AMOUNT }) { Text("Ingreso", fontSize = textFontSize.sp) }
                        }
                        Row(horizontalArrangement = Arrangement.spacedBy(containerSpacing.dp)) {
                            androidx.compose.material3.Button(
                                onClick = { protoState = BubbleProtoState.ASK_ROUTE_KM },
                                colors = androidx.compose.material3.ButtonDefaults.buttonColors(containerColor = protoPalette?.routeButtonBg ?: androidx.compose.ui.graphics.Color(0xFF1565C0))
                            ) { Text("Ruta", fontSize = textFontSize.sp) }
                            androidx.compose.material3.Button(
                                onClick = { entryTypeBuffer = "GASTO"; protoState = BubbleProtoState.ASK_ENTRY_AMOUNT },
                                colors = androidx.compose.material3.ButtonDefaults.buttonColors(containerColor = MaterialTheme.colorScheme.error)
                            ) { Text("Gasto", fontSize = textFontSize.sp) }
                        }
                    }
                }

                // --- Keypads y alertas ---
                BubbleProtoState.ASK_INITIAL_FUEL -> {
                    Column(modifier = Modifier.padding(containerPadding.dp)) {
                        Text("Litros tanque actual:", fontWeight = FontWeight.Bold, color = protoTextColor, fontSize = textFontSize.sp)
                        NumericKeypad(onComplete = { value ->
                            initialFuelBuffer = value
                            protoState = BubbleProtoState.ASK_GOAL
                        }, palette = protoPalette, buttonSize = keypadButtonSize, okHeight = keypadOkHeight, fontSize = keypadFontSize, okFontSize = keypadOkFontSize, spacing = keypadSpacing)
                    }
                }

                BubbleProtoState.ASK_GOAL -> {
                    Column(modifier = Modifier.padding(containerPadding.dp)) {
                        Text("Meta (\$):", fontWeight = FontWeight.Bold, color = protoTextColor, fontSize = textFontSize.sp)
                        NumericKeypad(onComplete = { goal ->
                            protoState = BubbleProtoState.IDLE
                            onPlay(goal, initialFuelBuffer)
                        }, palette = protoPalette, buttonSize = keypadButtonSize, okHeight = keypadOkHeight, fontSize = keypadFontSize, okFontSize = keypadOkFontSize, spacing = keypadSpacing)
                    }
                }

                BubbleProtoState.ASK_ENTRY_AMOUNT -> {
                    Column(modifier = Modifier.padding(containerPadding.dp)) {
                        Text(
                            text = if (entryTypeBuffer == "BENCINA") "Litros de bencina:" else "Monto para $entryTypeBuffer:",
                            fontWeight = FontWeight.Bold, color = protoTextColor, fontSize = textFontSize.sp
                        )
                        NumericKeypad(onComplete = { amount ->
                            onAddProtoEntry(entryTypeBuffer, amount)
                            protoState = BubbleProtoState.IDLE
                            onPlay(null, null)
                        }, palette = protoPalette, buttonSize = keypadButtonSize, okHeight = keypadOkHeight, fontSize = keypadFontSize, okFontSize = keypadOkFontSize, spacing = keypadSpacing)
                    }
                }

                BubbleProtoState.ASK_ROUTE_KM -> {
                    Column(modifier = Modifier.padding(containerPadding.dp)) {
                        Text("KM de la ruta:", fontWeight = FontWeight.Bold, color = protoTextColor, fontSize = textFontSize.sp)
                        NumericKeypad(onComplete = { routeKm ->
                            val totalFuelLiters = cachedProtoEntries
                                .filter { it.type == "BENCINA" }
                                .sumOf { it.amount }
                            val usedFuel = if (cachedVehicleEfficiency > 0) distance / cachedVehicleEfficiency else 0.0
                            val currentFuel = totalFuelLiters - usedFuel
                            val fuelNeeded = if (cachedVehicleEfficiency > 0) routeKm / cachedVehicleEfficiency else 0.0
                            val fuelAfterRoute = currentFuel - fuelNeeded
                            val rangeAfterRoute = fuelAfterRoute * cachedVehicleEfficiency
                            val reserveLiters = if (cachedVehicleEfficiency > 0) cachedMinReserveKm / cachedVehicleEfficiency else 0.0

                            routeAlertMessage = if (fuelAfterRoute < reserveLiters) {
                                val deficit = reserveLiters - fuelAfterRoute
                                "⚠️ NO alcanza.\nActual: ${String.format(Locale.getDefault(), "%.1f", currentFuel)} L\nNecesitas: ${String.format(Locale.getDefault(), "%.1f", fuelNeeded)} L\nFaltan: ${String.format(Locale.getDefault(), "%.1f", deficit)} L"
                            } else {
                                "✅ Alcanza.\nActual: ${String.format(Locale.getDefault(), "%.1f", currentFuel)} L\nUsarás: ${String.format(Locale.getDefault(), "%.1f", fuelNeeded)} L\nSobrante: ${String.format(Locale.getDefault(), "%.1f", fuelAfterRoute)} L (${String.format(Locale.getDefault(), "%.0f", rangeAfterRoute)} km)"
                            }
                            protoState = BubbleProtoState.SHOW_ROUTE_ALERT
                        }, palette = protoPalette, buttonSize = keypadButtonSize, okHeight = keypadOkHeight, fontSize = keypadFontSize, okFontSize = keypadOkFontSize, spacing = keypadSpacing)
                    }
                }

                BubbleProtoState.SHOW_ROUTE_ALERT -> {
                    Column(modifier = Modifier.padding(containerPadding.dp), horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.spacedBy(containerSpacing.dp)) {
                        Text(routeAlertMessage, fontWeight = FontWeight.Bold, color = protoTextColor, fontSize = textFontSize.sp)
                        androidx.compose.material3.Button(
                            onClick = { onPlay(null, null); protoState = BubbleProtoState.IDLE },
                            colors = androidx.compose.material3.ButtonDefaults.buttonColors(containerColor = MaterialTheme.colorScheme.primary)
                        ) { Text("Entendido", fontSize = textFontSize.sp) }
                    }
                }

                BubbleProtoState.EDIT_DESIGN -> {
                    val scrollState = rememberScrollState()
                    Column(
                        modifier = Modifier
                            .padding(16.dp)
                            .fillMaxWidth(0.95f)
                            .height(400.dp)
                            .verticalScroll(scrollState),
                        horizontalAlignment = Alignment.CenterHorizontally,
                        verticalArrangement = Arrangement.spacedBy(12.dp)
                    ) {
                        BubblePreview(
                            collapsedSize, expandedPadding, expandedSpacing, expandedCornerRadius, progressBarHeight,
                            plusButtonSize, playButtonSize, playIconSize, textFontSize, collapsedIconSize, collapsedTextSize,
                            expandedWidth, tonalElevation, shadowElevation, bubbleAlpha, innerSpacing, alertFontSize,
                            plusTextSize, goalTextSize, collapsedReserveTextSize, textAlpha, progressBarCornerRadius,
                            protoPalette, protoTextColor
                        )

                        Text("Dimensiones Base", fontWeight = FontWeight.Bold, color = protoTextColor, modifier = Modifier.padding(top = 8.dp))
                        
                        Column {
                            Text("Tamaño Colapsada: ${collapsedSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = collapsedSize, onValueChange = { collapsedSize = it }, valueRange = 40f..120f)
                        }
                        
                        Column {
                            Text("Ancho Expandida: ${expandedWidth.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = expandedWidth, onValueChange = { expandedWidth = it }, valueRange = 80f..250f)
                        }

                        Column {
                            Text("Padding Expandida: ${expandedPadding.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = expandedPadding, onValueChange = { expandedPadding = it }, valueRange = 0f..40f)
                        }

                        Column {
                            Text("Espaciado Expandida: ${expandedSpacing.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = expandedSpacing, onValueChange = { expandedSpacing = it }, valueRange = 0f..30f)
                        }

                        Column {
                            Text("Esquinas: ${expandedCornerRadius.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = expandedCornerRadius, onValueChange = { expandedCornerRadius = it }, valueRange = 0f..60f)
                        }

                        Text("Componentes", fontWeight = FontWeight.Bold, color = protoTextColor, modifier = Modifier.padding(top = 8.dp))

                        Column {
                            Text("Alto Barra: ${progressBarHeight.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = progressBarHeight, onValueChange = { progressBarHeight = it }, valueRange = 10f..50f)
                        }

                        Column {
                            Text("Botón '+': ${plusButtonSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = plusButtonSize, onValueChange = { plusButtonSize = it }, valueRange = 20f..60f)
                        }

                        Column {
                            Text("Botón Play/Pause: ${playButtonSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = playButtonSize, onValueChange = { playButtonSize = it }, valueRange = 20f..70f)
                        }

                        Column {
                            Text("Ícono Play/Pause: ${playIconSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = playIconSize, onValueChange = { playIconSize = it }, valueRange = 10f..50f)
                        }

                        Text("Visualización", fontWeight = FontWeight.Bold, color = protoTextColor, modifier = Modifier.padding(top = 8.dp))

                        Column {
                            Text("Transparencia: ${String.format("%.2f", bubbleAlpha)}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = bubbleAlpha, onValueChange = { bubbleAlpha = it }, valueRange = 0.3f..1f)
                        }

                        Column {
                            Text("Elevación Tonal: ${tonalElevation.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = tonalElevation, onValueChange = { tonalElevation = it }, valueRange = 0f..20f)
                        }

                        Column {
                            Text("Elevación Sombra: ${shadowElevation.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = shadowElevation, onValueChange = { shadowElevation = it }, valueRange = 0f..20f)
                        }

                        Text("Textos e Íconos", fontWeight = FontWeight.Bold, color = protoTextColor, modifier = Modifier.padding(top = 8.dp))

                        Column {
                            Text("Fuente General: ${textFontSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = textFontSize, onValueChange = { textFontSize = it }, valueRange = 6f..24f)
                        }

                        Column {
                            Text("Ícono Colapsada: ${collapsedIconSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = collapsedIconSize, onValueChange = { collapsedIconSize = it }, valueRange = 8f..40f)
                        }

                        Column {
                            Text("Fuente Colapsada: ${collapsedTextSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = collapsedTextSize, onValueChange = { collapsedTextSize = it }, valueRange = 6f..20f)
                        }

                        Text("Ajustes Finos", fontWeight = FontWeight.Bold, color = protoTextColor, modifier = Modifier.padding(top = 8.dp))

                        Column {
                            Text("Fuente Botón '+': ${plusTextSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = plusTextSize, onValueChange = { plusTextSize = it }, valueRange = 6f..32f)
                        }

                        Column {
                            Text("Fuente Meta: ${goalTextSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = goalTextSize, onValueChange = { goalTextSize = it }, valueRange = 6f..24f)
                        }

                        Column {
                            Text("Fuente Reserva Colapsada: ${collapsedReserveTextSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = collapsedReserveTextSize, onValueChange = { collapsedReserveTextSize = it }, valueRange = 4f..16f)
                        }

                        Column {
                            Text("Alpha Texto: ${String.format("%.2f", textAlpha)}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = textAlpha, onValueChange = { textAlpha = it }, valueRange = 0.2f..1f)
                        }

                        Column {
                            Text("Esquinas Barra: ${progressBarCornerRadius.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = progressBarCornerRadius, onValueChange = { progressBarCornerRadius = it }, valueRange = 0f..30f)
                        }

                        Text("Teclado y Otros", fontWeight = FontWeight.Bold, color = protoTextColor, modifier = Modifier.padding(top = 8.dp))

                        Column {
                            Text("Tamaño Botón: ${keypadButtonSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = keypadButtonSize, onValueChange = { keypadButtonSize = it }, valueRange = 30f..80f)
                        }

                        Column {
                            Text("Alto Botón OK: ${keypadOkHeight.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = keypadOkHeight, onValueChange = { keypadOkHeight = it }, valueRange = 30f..80f)
                        }

                        Column {
                            Text("Fuente Teclado: ${keypadFontSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = keypadFontSize, onValueChange = { keypadFontSize = it }, valueRange = 10f..40f)
                        }

                        Column {
                            Text("Fuente OK: ${keypadOkFontSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = keypadOkFontSize, onValueChange = { keypadOkFontSize = it }, valueRange = 10f..40f)
                        }

                        Column {
                            Text("Espaciado Teclas: ${keypadSpacing.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = keypadSpacing, onValueChange = { keypadSpacing = it }, valueRange = 0f..16f)
                        }

                        Column {
                            Text("Padding Contenedor: ${containerPadding.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = containerPadding, onValueChange = { containerPadding = it }, valueRange = 0f..40f)
                        }

                        Column {
                            Text("Espaciado Contenedor: ${containerSpacing.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = containerSpacing, onValueChange = { containerSpacing = it }, valueRange = 0f..32f)
                        }

                        Column {
                            Text("Espaciado Interno: ${innerSpacing.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = innerSpacing, onValueChange = { innerSpacing = it }, valueRange = 0f..16f)
                        }

                        Column {
                            Text("Fuente Alerta: ${alertFontSize.toInt()}", color = protoTextColor, fontSize = 11.sp)
                            Slider(value = alertFontSize, onValueChange = { alertFontSize = it }, valueRange = 6f..20f)
                        }

                        androidx.compose.material3.Button(
                            onClick = { protoState = BubbleProtoState.EXPANDED },
                            modifier = Modifier.fillMaxWidth().padding(top = 8.dp)
                        ) {
                            Text("Volver")
                        }
                    }
                }
            }
        }
    } else {
        // ==================== MODO NORMAL (sin cambios) ====================
        Surface(
            modifier = Modifier
                .pointerInput(Unit) {
                    detectDragGestures { change, dragAmount ->
                        change.consume()
                        onDrag(dragAmount.x, dragAmount.y)
                    }
                }
                .clip(RoundedCornerShape(32.dp)),
            color = bubbleColor,
            tonalElevation = 8.dp,
            shadowElevation = 8.dp
        ) {
            if (isExpanded) {
                Row(
                    modifier = Modifier.padding(8.dp),
                    horizontalArrangement = Arrangement.spacedBy(8.dp),
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    Text(
                        text = String.format(Locale.getDefault(), "%.1f", distance),
                        style = MaterialTheme.typography.labelLarge.copy(fontSize = 14.sp),
                        fontWeight = FontWeight.Bold,
                        color = MaterialTheme.colorScheme.onPrimaryContainer,
                        modifier = Modifier.padding(horizontal = 4.dp)
                    )

                    if (!isTracking) {
                        IconButton(
                            onClick = {
                                onPlay(null, null)
                                isExpanded = false
                            },
                            colors = IconButtonDefaults.iconButtonColors(
                                containerColor = MaterialTheme.colorScheme.primary,
                                contentColor = MaterialTheme.colorScheme.onPrimary
                            )
                        ) {
                            Icon(Icons.Default.PlayArrow, contentDescription = "Play")
                        }
                    } else {
                        IconButton(
                            onClick = {
                                onPause()
                                isExpanded = false
                            },
                            colors = IconButtonDefaults.iconButtonColors(
                                containerColor = MaterialTheme.colorScheme.secondary,
                                contentColor = MaterialTheme.colorScheme.onSecondary
                            )
                        ) {
                            Icon(Icons.Default.Pause, contentDescription = "Pause")
                        }
                    }

                    IconButton(
                        onClick = {
                            onStop()
                            isExpanded = false
                        },
                        colors = IconButtonDefaults.iconButtonColors(
                            containerColor = MaterialTheme.colorScheme.error,
                            contentColor = MaterialTheme.colorScheme.onError
                        )
                    ) {
                        Icon(Icons.Default.Stop, contentDescription = "Stop")
                    }
                }
            } else {
                Surface(
                    modifier = Modifier
                        .size(56.dp)
                        .pointerInput(Unit) {
                            detectTapGestures(
                                onPress = {
                                    longPressJob = scope.launch { delay(3000L); onLongPress() }
                                    val released = tryAwaitRelease()
                                    longPressJob?.cancel()
                                    if (released) isExpanded = true
                                }
                            )
                        },
                    shape = CircleShape,
                    color = bubbleColor,
                    tonalElevation = 8.dp,
                    shadowElevation = 8.dp
                ) {
                    Box(contentAlignment = Alignment.Center, modifier = Modifier.size(56.dp)) {
                        Column(horizontalAlignment = Alignment.CenterHorizontally, verticalArrangement = Arrangement.Center) {
                            Icon(Icons.Default.MyLocation, contentDescription = null, tint = iconTint, modifier = Modifier.size(18.dp))
                            if (isTracking) {
                                Text(
                                    text = String.format(Locale.getDefault(), "%.1f", distance),
                                    style = MaterialTheme.typography.labelSmall.copy(fontSize = 10.sp),
                                    fontWeight = FontWeight.Bold,
                                    color = MaterialTheme.colorScheme.onPrimaryContainer
                                )
                            }
                        }
                    }
                }
            }
        }
    }
}

@Composable
fun ProtoBubbleStats(
    palette: istudio.cl.regkm.ui.theme.AppColors.ProtoColorPalette? = null
) {
    val goal      by TrackingService.protoGoal.collectAsState()
    val missing   by TrackingService.protoMissing.collectAsState()
    val rangeKm   by TrackingService.protoRangeKm.collectAsState()
    val fuelAlert by TrackingService.protoFuelAlert.collectAsState()

    val textColor    = palette?.titleText ?: androidx.compose.ui.graphics.Color(0xFFFFCC80)
    val barFillColor = palette?.keypadOkBg ?: MaterialTheme.colorScheme.primary
    val barTrackColor = palette?.keypadButtonBg ?: MaterialTheme.colorScheme.surfaceVariant
    val alertColor   = androidx.compose.ui.graphics.Color(0xFFFF6B35)

    // Progreso: cuánto se ha completado de la meta
    val progress = if (goal > 0) ((goal - missing) / goal).toFloat().coerceIn(0f, 1f) else 0f

    // Formateo compacto: 15000 → "15K", 1500 → "2K" (ceil para falta)
    val goalText = if (goal >= 1000) "${(goal / 1000).toInt()}K" else "${goal.toInt()}"
    val missingText = if (missing >= 1000) {
        "${kotlin.math.ceil(missing / 1000).toInt()}K"
    } else {
        "${kotlin.math.ceil(missing).toInt()}"
    }

    Column(
        modifier = Modifier.padding(horizontal = 10.dp, vertical = 6.dp),
        verticalArrangement = Arrangement.spacedBy(3.dp)
    ) {
        // Meta arriba de la barra
        Text(
            text = "$$goalText",
            style = MaterialTheme.typography.labelSmall.copy(fontSize = 10.sp),
            color = textColor.copy(alpha = 0.7f),
            modifier = Modifier.fillMaxWidth(),
            textAlign = androidx.compose.ui.text.style.TextAlign.End
        )

        // Barra de progreso con "Falta" dentro
        Box(
            modifier = Modifier
                .fillMaxWidth()
                .height(18.dp)
                .clip(RoundedCornerShape(9.dp))
                .background(barTrackColor)
        ) {
            // Relleno de progreso
            Box(
                modifier = Modifier
                    .fillMaxHeight()
                    .fillMaxWidth(fraction = progress)
                    .clip(RoundedCornerShape(9.dp))
                    .background(barFillColor)
            )
            // Texto "Falta" centrado sobre la barra
            Text(
                text = "$$missingText",
                style = MaterialTheme.typography.labelSmall.copy(fontSize = 10.sp),
                fontWeight = FontWeight.Bold,
                color = androidx.compose.ui.graphics.Color.White,
                modifier = Modifier.align(Alignment.Center)
            )
        }

        // KM autonomía abajo de la barra, con alerta a la izquierda si aplica
        Row(
            verticalAlignment = Alignment.CenterVertically,
            horizontalArrangement = Arrangement.spacedBy(4.dp)
        ) {
            if (fuelAlert) {
                Text(
                    text = "⚠️",
                    style = MaterialTheme.typography.labelSmall.copy(fontSize = 10.sp)
                )
            }
            Text(
                text = "${String.format(Locale.getDefault(), "%.1f", rangeKm)} km",
                style = MaterialTheme.typography.labelSmall.copy(fontSize = 10.sp),
                fontWeight = if (fuelAlert) FontWeight.Bold else FontWeight.Normal,
                color = if (fuelAlert) alertColor else textColor.copy(alpha = 0.7f)
            )
        }
    }
}
