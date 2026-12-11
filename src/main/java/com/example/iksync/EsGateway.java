package com.example.iksync;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Map;
import javax.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import static com.example.iksync.Models.*;

@Component
public class EsGateway {
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final ObjectMapper mapper;
    private final String url;
    private final String index;

    public EsGateway(ObjectMapper mapper, @Value("${lab.es-url}") String url,
                     @Value("${lab.es-index}") String index) {
        if (!index.matches("[a-z0-9][a-z0-9_-]{0,63}")) {
            throw new IllegalArgumentException("Invalid lab index name");
        }
        this.mapper = mapper;
        this.url = url.replaceAll("/+$", "");
        this.index = index;
    }

    @PostConstruct
    public void ensureIkMapping() {
        Map<String, Object> fields = Map.of(
                "id", Map.of("type", "keyword"),
                "name", Map.of("type", "text", "analyzer", "ik_max_word", "search_analyzer", "ik_smart"),
                "category", Map.of("type", "keyword"), "price", Map.of("type", "double"),
                "sales", Map.of("type", "integer"), "status", Map.of("type", "keyword"),
                "version", Map.of("type", "long"));
        HttpResult existing = request("GET", "/" + index + "/_mapping", null);
        HttpResult result;
        if (existing.httpStatus() == 404) {
            result = request("PUT", "/" + index, Map.of(
                    "settings", Map.of("number_of_shards", 1, "number_of_replicas", 0),
                    "mappings", Map.of("properties", fields)));
        } else {
            requireSuccess(existing);
            result = request("PUT", "/" + index + "/_mapping", Map.of("properties", fields));
        }
        requireSuccess(result);
    }

    public HttpResult index(Dish dish) {
        return request("PUT", "/" + index + "/_doc/" + dish.id()
                + "?version=" + dish.version() + "&version_type=external_gte&refresh=wait_for", dish);
    }

    public HttpResult get(String id) {
        checkId(id);
        return request("GET", "/" + index + "/_doc/" + id, null);
    }

    private void requireSuccess(HttpResult result) {
        if (result.httpStatus() < 200 || result.httpStatus() >= 300) {
            throw new IllegalStateException("ES initialization HTTP " + result.httpStatus() + ": " + result.body());
        }
    }

    private HttpResult request(String method, String path, Object body) {
        try {
            HttpRequest.BodyPublisher data = body == null ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofString(mapper.writeValueAsString(body));
            HttpRequest request = HttpRequest.newBuilder(URI.create(url + path))
                    .timeout(Duration.ofSeconds(10)).header("Content-Type", "application/json")
                    .method(method, data).build();
            HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString());
            return new HttpResult(response.statusCode(), mapper.readTree(response.body()));
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("ES HTTP interrupted", failure);
        } catch (IOException failure) {
            throw new IllegalStateException("ES HTTP transport/JSON failure", failure);
        }
    }
}
