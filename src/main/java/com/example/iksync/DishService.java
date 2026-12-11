package com.example.iksync;

import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import static com.example.iksync.Models.*;

@Service
public class DishService {
    private final SyncStore store;

    public DishService(SyncStore store) { this.store = store; }

    @Transactional
    public WriteResult create(String id, DishInput input) {
        checkId(id);
        validate(input);
        if (store.find(id, true) != null) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Dish already exists");
        }
        Dish dish = from(id, input, 1);
        store.insert(dish);
        return withOutbox(dish);
    }

    @Transactional
    public WriteResult update(String id, DishInput input) {
        checkId(id);
        validate(input);
        Dish previous = store.find(id, true);
        if (previous == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Dish not found");
        }
        Dish dish = from(id, input, Math.addExact(previous.version(), 1));
        store.update(dish);
        return withOutbox(dish);
    }

    private WriteResult withOutbox(Dish dish) {
        ChangeEvent event = new ChangeEvent(UUID.randomUUID().toString(), dish.id(), dish.version());
        store.enqueue(event);
        return new WriteResult(dish, event.eventId());
    }

    private Dish from(String id, DishInput input, long version) {
        return new Dish(id, input.name(), input.category(), input.price(), input.sales(), input.status(), version);
    }
}
