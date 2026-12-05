package com.platform.operations;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import com.sun.net.httpserver.HttpServer;

/** Entry point for the local operations REST facade. */
public final class OpsApp {
    private OpsApp() {}

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(System.getenv().getOrDefault("OPS_API_PORT", "7444"));
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule())
                .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE);
        OpsService service = new OpsService(mapper);
        HttpServer server = new OpsHttpApi(mapper, service).createServer(port);
        server.start();
        System.out.println("operations-service listening on 127.0.0.1:" + port);
    }
}
