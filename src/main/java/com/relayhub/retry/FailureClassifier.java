package com.relayhub.retry;

import com.relayhub.http.WebhookDeliveryResult;
import java.net.ConnectException;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpTimeoutException;
import java.net.SocketTimeoutException;
import org.springframework.stereotype.Component;

@Component
public class FailureClassifier {
    public FailureDecision classify(WebhookDeliveryResult result) {
        if (result.httpStatus() == 429) {
            return new FailureDecision(true, "HTTP_429", "HTTP_RETRYABLE");
        }
        if (result.httpStatus() == 503) {
            return new FailureDecision(true, "HTTP_503", "HTTP_RETRYABLE");
        }
        return new FailureDecision(false, "HTTP_" + result.httpStatus(), "HTTP_PERMANENT");
    }

    public FailureDecision classify(RuntimeException exception) {
        if (hasCause(exception, ConnectException.class) || hasCause(exception, HttpConnectTimeoutException.class)) {
            return new FailureDecision(true, "HTTP_CONNECTION_FAILURE", "HTTP_CONNECTION");
        }
        if (hasCause(exception, HttpTimeoutException.class) || hasCause(exception, SocketTimeoutException.class)) {
            return new FailureDecision(true, "HTTP_TIMEOUT_AMBIGUOUS", "HTTP_TIMEOUT");
        }
        return new FailureDecision(false, "HTTP_CLIENT_FAILURE", "HTTP_CLIENT_FAILURE");
    }

    private static boolean hasCause(Throwable throwable, Class<? extends Throwable> expected) {
        Throwable current = throwable;
        while (current != null) {
            if (expected.isInstance(current)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }
}
