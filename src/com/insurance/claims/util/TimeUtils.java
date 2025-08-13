package com.insurance.claims.util;

public class TimeUtils {
    public static void sleepSilently(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException ignored) {}
    }
}