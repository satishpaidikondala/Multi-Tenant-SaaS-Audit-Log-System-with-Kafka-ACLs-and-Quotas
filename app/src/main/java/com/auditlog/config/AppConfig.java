package com.auditlog.config;

import io.minio.MinioClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class AppConfig {

    @Value("${minio.endpoint}")
    private String minioEndpoint;

    @Value("${minio.access.key}")
    private String minioAccessKey;

    @Value("${minio.secret.key}")
    private String minioSecretKey;

    @Bean
    public MinioClient minioClient() {
        String host = minioEndpoint.contains(":") ? minioEndpoint.split(":")[0] : minioEndpoint;
        int port = minioEndpoint.contains(":") ? Integer.parseInt(minioEndpoint.split(":")[1]) : 9000;
        return MinioClient.builder()
                .endpoint(host, port, false)
                .credentials(minioAccessKey, minioSecretKey)
                .build();
    }
}
