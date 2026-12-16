package com.fluxwms.server;

import android.os.Bundle;
import com.getcapacitor.BridgeActivity;

public class MainActivity extends BridgeActivity {
    @Override
    public void onCreate(Bundle savedInstanceState) {
        registerPlugin(FluxServerPlugin.class);
        super.onCreate(savedInstanceState);
    }
}
