package org.kafka.resiliency.security;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

/**
 * Security configuration for Kafka Consumer Resiliency
 * Supports SASL, SSL, OAuth, and mTLS authentication
 */
@ConfigurationProperties(prefix = "kcr.kafka.security")
@Validated
public class KafkaSecurityProperties {

    /**
     * Security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL)
     */
    @NotBlank
    private String protocol = "PLAINTEXT";

    /**
     * SSL configuration
     */
    private Ssl ssl = new Ssl();

    /**
     * SASL configuration
     */
    private Sasl sasl = new Sasl();

    /**
     * OAuth configuration for modern authentication
     */
    private OAuth oauth = new OAuth();

    public static class Ssl {
        private String keystoreLocation;
        private String keystorePassword;
        private String keystoreType = "JKS";
        private String truststoreLocation;
        private String truststorePassword;
        private String truststoreType = "JKS";
        private String protocol = "TLSv1.2";
        private String algorithm = "SunX509";
        private boolean hostnameVerification = true;

        // Getters and setters
        public String getKeystoreLocation() { return keystoreLocation; }
        public void setKeystoreLocation(String keystoreLocation) { this.keystoreLocation = keystoreLocation; }
        public String getKeystorePassword() { return keystorePassword; }
        public void setKeystorePassword(String keystorePassword) { this.keystorePassword = keystorePassword; }
        public String getKeystoreType() { return keystoreType; }
        public void setKeystoreType(String keystoreType) { this.keystoreType = keystoreType; }
        public String getTruststoreLocation() { return truststoreLocation; }
        public void setTruststoreLocation(String truststoreLocation) { this.truststoreLocation = truststoreLocation; }
        public String getTruststorePassword() { return truststorePassword; }
        public void setTruststorePassword(String truststorePassword) { this.truststorePassword = truststorePassword; }
        public String getTruststoreType() { return truststoreType; }
        public void setTruststoreType(String truststoreType) { this.truststoreType = truststoreType; }
        public String getProtocol() { return protocol; }
        public void setProtocol(String protocol) { this.protocol = protocol; }
        public String getAlgorithm() { return algorithm; }
        public void setAlgorithm(String algorithm) { this.algorithm = algorithm; }
        public boolean isHostnameVerification() { return hostnameVerification; }
        public void setHostnameVerification(boolean hostnameVerification) { this.hostnameVerification = hostnameVerification; }
    }

    public static class Sasl {
        private String mechanism = "PLAIN";
        private String username;
        private String password;
        private String jaasConfig;
        private String kerberosServiceName;
        private String kerberosRealm;

        // Getters and setters
        public String getMechanism() { return mechanism; }
        public void setMechanism(String mechanism) { this.mechanism = mechanism; }
        public String getUsername() { return username; }
        public void setUsername(String username) { this.username = username; }
        public String getPassword() { return password; }
        public void setPassword(String password) { this.password = password; }
        public String getJaasConfig() { return jaasConfig; }
        public void setJaasConfig(String jaasConfig) { this.jaasConfig = jaasConfig; }
        public String getKerberosServiceName() { return kerberosServiceName; }
        public void setKerberosServiceName(String kerberosServiceName) { this.kerberosServiceName = kerberosServiceName; }
        public String getKerberosRealm() { return kerberosRealm; }
        public void setKerberosRealm(String kerberosRealm) { this.kerberosRealm = kerberosRealm; }
    }

    public static class OAuth {
        private boolean enabled = false;
        private String clientId;
        private String clientSecret;
        private String tokenEndpointUrl;
        private String scope;
        private long tokenRefreshMarginMs = 60000; // 1 minute
        private long tokenExpiryBufferMs = 30000; // 30 seconds

        // Getters and setters
        public boolean isEnabled() { return enabled; }
        public void setEnabled(boolean enabled) { this.enabled = enabled; }
        public String getClientId() { return clientId; }
        public void setClientId(String clientId) { this.clientId = clientId; }
        public String getClientSecret() { return clientSecret; }
        public void setClientSecret(String clientSecret) { this.clientSecret = clientSecret; }
        public String getTokenEndpointUrl() { return tokenEndpointUrl; }
        public void setTokenEndpointUrl(String tokenEndpointUrl) { this.tokenEndpointUrl = tokenEndpointUrl; }
        public String getScope() { return scope; }
        public void setScope(String scope) { this.scope = scope; }
        public long getTokenRefreshMarginMs() { return tokenRefreshMarginMs; }
        public void setTokenRefreshMarginMs(long tokenRefreshMarginMs) { this.tokenRefreshMarginMs = tokenRefreshMarginMs; }
        public long getTokenExpiryBufferMs() { return tokenExpiryBufferMs; }
        public void setTokenExpiryBufferMs(long tokenExpiryBufferMs) { this.tokenExpiryBufferMs = tokenExpiryBufferMs; }
    }

    // Main class getters and setters
    public String getProtocol() { return protocol; }
    public void setProtocol(String protocol) { this.protocol = protocol; }
    public Ssl getSsl() { return ssl; }
    public void setSsl(Ssl ssl) { this.ssl = ssl; }
    public Sasl getSasl() { return sasl; }
    public void setSasl(Sasl sasl) { this.sasl = sasl; }
    public OAuth getOauth() { return oauth; }
    public void setOauth(OAuth oauth) { this.oauth = oauth; }
}
