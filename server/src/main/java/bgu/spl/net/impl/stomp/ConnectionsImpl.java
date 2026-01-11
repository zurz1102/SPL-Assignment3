package bgu.spl.net.impl.stomp;

import bgu.spl.net.srv.ConnectionHandler;
import bgu.spl.net.srv.Connections;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

public class ConnectionsImpl<T> implements Connections<T> {

    private final ConcurrentHashMap<Integer, ConnectionHandler<T>> activeConnections;
    private final ConcurrentHashMap<String, ConcurrentLinkedQueue<Integer>> channels;
    private final AtomicInteger idCounter;

    public ConnectionsImpl() {
        this.activeConnections = new ConcurrentHashMap<>();
        this.channels = new ConcurrentHashMap<>();
        this.idCounter = new AtomicInteger(0); 
    }

    public int connect(ConnectionHandler<T> handler) {
        int id = idCounter.getAndIncrement(); 
        activeConnections.put(id, handler);   
        return id;                            
    }

    @Override
    public boolean send(int connectionId, T msg) {
        ConnectionHandler<T> handler = activeConnections.get(connectionId);
        if (handler == null) {
            return false; 
        }
        handler.send(msg); 
        return true;
    }

    @Override
    public void send(String channel, T msg) {
        ConcurrentLinkedQueue<Integer> subscribers = channels.get(channel);
        if (subscribers != null) {
            for (Integer connectionId : subscribers) {
                send(connectionId, msg); 
            }
        }
    }

    @Override
    public void disconnect(int connectionId) {
        activeConnections.remove(connectionId);
        for (ConcurrentLinkedQueue<Integer> subscribers : channels.values()) {
            subscribers.remove(connectionId); 
        }
    }


    public void subscribe(String channel, int connectionId) {
        ConcurrentLinkedQueue<Integer> subscribers = channels.get(channel);
        if (subscribers == null) {
            subscribers = new ConcurrentLinkedQueue<>();
            ConcurrentLinkedQueue<Integer> existing = channels.putIfAbsent(channel, subscribers);
            if (existing != null) {
                subscribers = existing;
            }
        }
        subscribers.add(connectionId);
    }

    public void unsubscribe(String channel, int connectionId) {
        ConcurrentLinkedQueue<Integer> subscribers = channels.get(channel);
        if (subscribers != null) {
            subscribers.remove(connectionId);
        }
    }
}