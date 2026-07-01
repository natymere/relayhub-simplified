package com.relayhub.config;

public final class LifecyclePhases {
    public static final int BACKGROUND_MAINTENANCE = 100;
    public static final int DELIVERY_EXECUTOR = 200;
    public static final int KAFKA_INTAKE = 300;

    private LifecyclePhases() {
    }
}
