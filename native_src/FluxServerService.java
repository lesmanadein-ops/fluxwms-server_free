package com.fluxwms.server;

import android.app.Notification;
import android.app.NotificationChannel;
import android.app.NotificationManager;
import android.app.PendingIntent;
import android.app.Service;
import android.content.Context;
import android.content.Intent;
import android.content.SharedPreferences;
import android.net.wifi.WifiManager;
import android.os.Build;
import android.os.IBinder;
import android.os.PowerManager;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.Inet4Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;

public class FluxServerService extends Service {
    public static final String CHANNEL_ID = "fluxwms_server_channel";
    public static final String ACTION_START = "com.fluxwms.server.START";
    public static final String ACTION_STOP = "com.fluxwms.server.STOP";
    private static final String PREFS = "flux_server_prefs";

    private static volatile Process serverProc = null;
    private static volatile boolean running = false;
    private static volatile int activePort = 8080;
    private static final List<String> logs = Collections.synchronizedList(new ArrayList<>());

    private PowerManager.WakeLock wakeLock = null;
    private WifiManager.WifiLock wifiLock = null;

    public static boolean isRunning() {
        return running && serverProc != null && isProcAlive(serverProc);
    }

    public static int getActivePort() {
        return activePort;
    }

    public static List<String> getLogs() {
        synchronized (logs) {
            return new ArrayList<>(logs);
        }
    }

    private static boolean isProcAlive(Process p) {
        try {
            p.exitValue();
            return false;
        } catch (IllegalThreadStateException e) {
            return true;
        }
    }

    private static void addLog(String line) {
        synchronized (logs) {
            logs.add(line);
            if (logs.size() > 100) {
                logs.remove(0);
            }
        }
    }

    public static String getLocalIpAddress() {
        try {
            Enumeration<NetworkInterface> en = NetworkInterface.getNetworkInterfaces();
            while (en.hasMoreElements()) {
                NetworkInterface intf = en.nextElement();
                if (!intf.isUp() || intf.isLoopback()) continue;
                Enumeration<InetAddress> addrs = intf.getInetAddresses();
                while (addrs.hasMoreElements()) {
                    InetAddress addr = addrs.nextElement();
                    if (!addr.isLoopbackAddress() && addr instanceof Inet4Address) {
                        return addr.getHostAddress();
                    }
                }
            }
        } catch (Exception ignored) {}
        return "127.0.0.1";
    }

    @Override
    public void onCreate() {
        super.onCreate();
        createChannel();
    }

    @Override
    public int onStartCommand(Intent intent, int flags, int startId) {
        String action = intent != null ? intent.getAction() : ACTION_START;
        if (ACTION_STOP.equals(action)) {
            stopServerProcess();
            stopForeground(true);
            stopSelf();
            return START_NOT_STICKY;
        }

        SharedPreferences sp = getSharedPreferences(PREFS, Context.MODE_PRIVATE);
        String dbUrl = intent != null && intent.hasExtra("dbUrl")
                ? intent.getStringExtra("dbUrl")
                : sp.getString("dbUrl", "");
        String accessKey = intent != null && intent.hasExtra("accessKey")
                ? intent.getStringExtra("accessKey")
                : sp.getString("accessKey", "");
        int port = intent != null ? intent.getIntExtra("port", sp.getInt("port", 8080)) : sp.getInt("port", 8080);
        if (port <= 0) port = 8080;
        activePort = port;

        sp.edit().putString("dbUrl", dbUrl).putString("accessKey", accessKey).putInt("port", port).apply();

        startForeground(101, buildNotification("Menjalankan FluxWMS Server di port " + port + "..."));
        acquireLocks();
        startServerProcess(dbUrl, accessKey, port);
        return START_STICKY;
    }

    private void startServerProcess(String dbUrl, String accessKey, int port) {
        stopServerProcess();
        if (dbUrl == null || dbUrl.trim().isEmpty()) {
            addLog("[ERROR] DATABASE_URL kosong — isi URL Neon PostgreSQL dulu");
            running = false;
            return;
        }
        new Thread(() -> {
            try {
                File staticDir = new File(getFilesDir(), "static");
                if (!staticDir.exists()) staticDir.mkdirs();
                File outHtml = new File(staticDir, "index.html");
                try (InputStream in = getAssets().open("static/index.html");
                     FileOutputStream out = new FileOutputStream(outHtml)) {
                    byte[] buf = new byte[16384];
                    int len;
                    while ((len = in.read(buf)) > 0) out.write(buf, 0, len);
                }

                String binPath = getApplicationInfo().nativeLibraryDir + "/libfluxwms_server.so";
                File binFile = new File(binPath);
                if (!binFile.exists()) {
                    addLog("[ERROR] Binary server tidak ditemukan: " + binPath);
                    running = false;
                    return;
                }

                ProcessBuilder pb = new ProcessBuilder(binPath);
                pb.directory(getFilesDir());
                pb.redirectErrorStream(true);
                pb.environment().put("DATABASE_URL", dbUrl.trim());
                if (accessKey != null && !accessKey.trim().isEmpty()) {
                    pb.environment().put("WMS_ACCESS_KEY", accessKey.trim());
                }
                pb.environment().put("PORT", String.valueOf(port));
                pb.environment().put("RUST_LOG", "info");

                addLog("[INFO] Memulai server Rust di port " + port + "...");
                Process p = pb.start();
                serverProc = p;
                running = true;

                String ip = getLocalIpAddress();
                updateNotification("Aktif • http://" + ip + ":" + port);

                try (BufferedReader br = new BufferedReader(new InputStreamReader(p.getInputStream()))) {
                    String line;
                    while ((line = br.readLine()) != null) {
                        addLog(line);
                    }
                }
                int code = p.waitFor();
                addLog("[EXIT] Server berhenti (kode " + code + ")");
            } catch (Exception e) {
                addLog("[ERROR] " + e.getMessage());
            } finally {
                running = false;
                serverProc = null;
            }
        }).start();
    }

    private void stopServerProcess() {
        running = false;
        if (serverProc != null) {
            try { serverProc.destroy(); } catch (Exception ignored) {}
            try { serverProc.destroyForcibly(); } catch (Exception ignored) {}
            serverProc = null;
            addLog("[INFO] Server dihentikan oleh pengguna");
        }
    }

    private void acquireLocks() {
        try {
            if (wakeLock == null) {
                PowerManager pm = (PowerManager) getSystemService(Context.POWER_SERVICE);
                wakeLock = pm.newWakeLock(PowerManager.PARTIAL_WAKE_LOCK, "FluxWMS::ServerWake");
            }
            if (wakeLock != null && !wakeLock.isHeld()) wakeLock.acquire();
        } catch (Exception ignored) {}
        try {
            if (wifiLock == null) {
                WifiManager wm = (WifiManager) getApplicationContext().getSystemService(Context.WIFI_SERVICE);
                wifiLock = wm.createWifiLock(WifiManager.WIFI_MODE_FULL_HIGH_PERF, "FluxWMS::WifiLock");
            }
            if (wifiLock != null && !wifiLock.isHeld()) wifiLock.acquire();
        } catch (Exception ignored) {}
    }

    private void releaseLocks() {
        try { if (wakeLock != null && wakeLock.isHeld()) wakeLock.release(); } catch (Exception ignored) {}
        try { if (wifiLock != null && wifiLock.isHeld()) wifiLock.release(); } catch (Exception ignored) {}
    }

    private void createChannel() {
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            NotificationChannel ch = new NotificationChannel(CHANNEL_ID, "FluxWMS Server", NotificationManager.IMPORTANCE_LOW);
            NotificationManager nm = getSystemService(NotificationManager.class);
            if (nm != null) nm.createNotificationChannel(ch);
        }
    }

    private void updateNotification(String text) {
        NotificationManager nm = (NotificationManager) getSystemService(Context.NOTIFICATION_SERVICE);
        if (nm != null) nm.notify(101, buildNotification(text));
    }

    private Notification buildNotification(String text) {
        Intent openIntent = new Intent(this, MainActivity.class);
        PendingIntent pi = PendingIntent.getActivity(this, 0, openIntent, PendingIntent.FLAG_IMMUTABLE);

        Intent stopIntent = new Intent(this, FluxServerService.class);
        stopIntent.setAction(ACTION_STOP);
        PendingIntent stopPi = PendingIntent.getService(this, 1, stopIntent, PendingIntent.FLAG_IMMUTABLE);

        Notification.Builder b = Build.VERSION.SDK_INT >= Build.VERSION_CODES.O
                ? new Notification.Builder(this, CHANNEL_ID)
                : new Notification.Builder(this);
        return b.setContentTitle("FluxWMS Server")
                .setContentText(text)
                .setSmallIcon(android.R.drawable.stat_notify_sync)
                .setContentIntent(pi)
                .addAction(android.R.drawable.ic_media_pause, "Stop", stopPi)
                .setOngoing(true)
                .build();
    }

    @Override
    public void onDestroy() {
        stopServerProcess();
        releaseLocks();
        super.onDestroy();
    }

    @Override
    public IBinder onBind(Intent intent) {
        return null;
    }
}
