package com.example.iksync;

import java.util.LinkedHashMap;
import java.util.Map;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import static com.example.iksync.Models.*;

@RestController
@RequestMapping("/api")
public class ApiController {
    private final DishService service;
    private final SyncStore store;
    private final EsGateway es;

    public ApiController(DishService service, SyncStore store, EsGateway es) {
        this.service = service;
        this.store = store;
        this.es = es;
    }

    @GetMapping("/health")
    public Map<String, Object> health() {
        return Map.of("status", "UP", "mysqlSelect1", store.ping());
    }

    @PostMapping("/dishes/{id}")
    @ResponseStatus(HttpStatus.CREATED)
    public WriteResult create(@PathVariable String id, @RequestBody DishInput input) {
        return service.create(id, input);
    }

    @PutMapping("/dishes/{id}")
    public WriteResult update(@PathVariable String id, @RequestBody DishInput input) {
        return service.update(id, input);
    }

    @GetMapping("/dishes/{id}")
    public ResponseEntity<Dish> dish(@PathVariable String id) {
        checkId(id);
        Dish dish = store.find(id, false);
        return dish == null ? ResponseEntity.notFound().build() : ResponseEntity.ok(dish);
    }

    @GetMapping("/dishes/{id}/state")
    public Map<String, Object> state(@PathVariable String id) {
        checkId(id);
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("dish", store.find(id, false));
        result.put("outbox", store.outbox(id));
        result.put("attempts", store.attempts(id));
        result.put("es", es.get(id));
        return result;
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<?> badRequest(IllegalArgumentException failure) {
        return ResponseEntity.badRequest().body(Map.of("error", failure.getMessage()));
    }

    @ExceptionHandler(DuplicateKeyException.class)
    public ResponseEntity<?> duplicate() {
        return ResponseEntity.status(HttpStatus.CONFLICT).body(Map.of("error", "Duplicate dish/version"));
    }
}
