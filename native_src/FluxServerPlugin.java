package com.fluxwms.server;

import android.content.Context;
import android.content.Intent;
import android.net.Uri;
import android.os.Build;
import android.os.PowerManager;
import android.provider.Settings;

import com.getcapacitor.JSArray;
import com.getcapacitor.JSObject;
import com.getcapacitor.Plugin;
import com.getcapacitor.PluginCall;
import com.getcapacitor.PluginMethod;
import com.getcapacitor.annotation.CapacitorPlugin;

@CapacitorPlugin(name = "FluxServer")
public class FluxServerPlugin extends Plugin {

    @PluginMethod
    public void startServer(PluginCall call) {
        String dbUrl = call.getString("databaseUrl", "");
        String accessKey = call.getString("accessKey", "");
        Integer port = call.getInt("port", 8080);

        Intent i = new Intent(getContext(), FluxServerService.class);
        i.setAction(FluxServerService.ACTION_START);
        i.putExtra("dbUrl", dbUrl);
        i.putExtra("accessKey", accessKey);
        i.putExtra("port", port != null ? port : 8080);

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.O) {
            getContext().startForegroundService(i);
        } else {
            getContext().startService(i);
        }
        JSObject ret = new JSObject();
        ret.put("ok", true);
        call.resolve(ret);
    }

    @PluginMethod
    public void stopServer(PluginCall call) {
        Intent i = new Intent(getContext(), FluxServerService.class);
        i.setAction(FluxServerService.ACTION_STOP);
        getContext().startService(i);
        JSObject ret = new JSObject();
        ret.put("ok", true);
        call.resolve(ret);
    }

    @PluginMethod
    public void getStatus(PluginCall call) {
        JSObject ret = new JSObject();
        ret.put("running", FluxServerService.isRunning());
        ret.put("port", FluxServerService.getActivePort());
        ret.put("localIp", FluxServerService.getLocalIpAddress());
        boolean batteryIgnored = true;
        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
            PowerManager pm = (PowerManager) getContext().getSystemService(Context.POWER_SERVICE);
            if (pm != null) batteryIgnored = pm.isIgnoringBatteryOptimizations(getContext().getPackageName());
        }
        ret.put("batteryOptimized", !batteryIgnored);
        JSArray arr = new JSArray();
        for (String line : FluxServerService.getLogs()) arr.put(line);
        ret.put("logs", arr);
        call.resolve(ret);
    }

    @PluginMethod
    public void openBatterySettings(PluginCall call) {
        try {
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                Intent i = new Intent(Settings.ACTION_REQUEST_IGNORE_BATTERY_OPTIMIZATIONS);
                i.setData(Uri.parse("package:" + getContext().getPackageName()));
                getActivity().startActivity(i);
            }
        } catch (Exception e) {
            try {
                getActivity().startActivity(new Intent(Settings.ACTION_IGNORE_BATTERY_OPTIMIZATION_SETTINGS));
            } catch (Exception ignored) {}
        }
        call.resolve();
    }
}
