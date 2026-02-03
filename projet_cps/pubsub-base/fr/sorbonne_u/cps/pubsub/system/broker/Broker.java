package fr.sorbonne_u.cps.pubsub.system.broker;

import java.util.HashMap;
import java.util.Map;

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyRegisteredException;
import fr.sorbonne_u.cps.pubsub.exceptions.NotSubscribedChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublishingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.ReceivingCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI.RegistrationClass;
import fr.sorbonne_u.cps.pubsub.system.clients.ClientComponent;

@OfferedInterfaces(offered = {
    RegistrationCI.class,
    PublishingCI.class,
    PrivilegedClientCI.class
})
public class Broker extends AbstractComponent
{

    // clients enregistrés : receptionPortURI -> classe
    protected final Map<String, RegistrationClass> registeredClients;

    protected final Map<String, Channel> channels;

    protected static class Channel {
        Map<String, Subscription> subscriptions = new HashMap<>();
    }

    protected static class Subscription {
        MessageFilterI filter;
        ReceivingCI receivingCI;
    }

    public Broker() throws Exception
    {
        super(1, 1);
        this.registeredClients = new HashMap<>();
        this.channels = new HashMap<>();

        channels.put("channel0", new Channel());
        channels.put("channel1", new Channel());

        this.toggleTracing();
        this.traceMessage("Broker initialisé\n");
    }

    // ========================
    // === REGISTRATION =======
    // ========================

    public synchronized boolean registered(String receptionPortURI)
    {
        return registeredClients.containsKey(receptionPortURI);
    }

    public synchronized boolean registered(
        String receptionPortURI,
        RegistrationClass rc
    ) {
        return registeredClients.containsKey(receptionPortURI)
            && registeredClients.get(receptionPortURI) == rc;
    }

    public synchronized String register(
        String receptionPortURI,
        RegistrationClass rc
    ) throws AlreadyRegisteredException
    {
        if (registeredClients.containsKey(receptionPortURI)) {
            throw new AlreadyRegisteredException(receptionPortURI);
        }

        registeredClients.put(receptionPortURI, rc);
        this.traceMessage("Client enregistré : " + receptionPortURI + "\n");

        // URI du port publishing du broker (unique à ce stade)
        return ClientComponent.PUBLISHING_INBOUND_URI;
    }

    public synchronized String modifyServiceClass(
        String receptionPortURI,
        RegistrationClass rc
    ) throws AlreadyRegisteredException
    {
        if (!registeredClients.containsKey(receptionPortURI)) {
            throw new AlreadyRegisteredException(receptionPortURI);
        }

        registeredClients.put(receptionPortURI, rc);
        return ClientComponent.PUBLISHING_INBOUND_URI;
    }

    public synchronized void unregister(
        String receptionPortURI
    ) throws UnknownIdentifierException
    {
        if (!registeredClients.containsKey(receptionPortURI)) {
            throw new UnknownIdentifierException(receptionPortURI);
        }

        registeredClients.remove(receptionPortURI);

        // désabonnement de tous les canaux
        for (Channel c : channels.values()) {
            c.subscriptions.remove(receptionPortURI);
        }
    }

    // ========================
    // === CANAUX ============
    // ========================

    public synchronized boolean channelExists(String channel)
    {
        return channels.containsKey(channel);
    }

    public synchronized boolean subscribed(
        String receptionPortURI,
        String channel
    ) throws UnknownChannelException
    {
        if (!channels.containsKey(channel)) {
            throw new UnknownChannelException(channel);
        }
        return channels.get(channel).subscriptions
            .containsKey(receptionPortURI);
    }

    public synchronized void subscribe(
        String receptionPortURI,
        String channel,
        MessageFilterI filter
    ) throws UnknownChannelException
    {
        if (!channels.containsKey(channel)) {
            throw new UnknownChannelException(channel);
        }

        Subscription s = new Subscription();
        s.filter = filter;
        s.receivingCI = null; // injecté via le connecteur

        channels.get(channel)
            .subscriptions
            .put(receptionPortURI, s);

        this.traceMessage(
            receptionPortURI + " abonné à " + channel + "\n"
        );
    }

    public synchronized void unsubscribe(
        String receptionPortURI,
        String channel
    ) throws UnknownChannelException, NotSubscribedChannelException
    {
        if (!channels.containsKey(channel)) {
            throw new UnknownChannelException(channel);
        }

        if (!channels.get(channel).subscriptions
                .containsKey(receptionPortURI)) {
            throw new NotSubscribedChannelException(channel);
        }

        channels.get(channel).subscriptions.remove(receptionPortURI);
    }

    public synchronized boolean modifyFilter(
        String receptionPortURI,
        String channel,
        MessageFilterI filter
    ) throws UnknownChannelException, NotSubscribedChannelException
    {
        if (!channels.containsKey(channel)) {
            throw new UnknownChannelException(channel);
        }

        Subscription s = channels.get(channel)
            .subscriptions
            .get(receptionPortURI);

        if (s == null) {
            throw new NotSubscribedChannelException(channel);
        }

        s.filter = filter;
        return true;
    }

    // ========================
    // === PUBLICATION =======
    // ========================

    public synchronized void publish(
        String receptionPortURI,
        String channel,
        MessageI message
    ) throws UnknownChannelException
    {
        if (!channels.containsKey(channel)) {
            throw new UnknownChannelException(channel);
        }

        Channel c = channels.get(channel);

        for (Subscription s : c.subscriptions.values()) {
            if (s.filter.match(message)) {
                try {
                    s.receivingCI.receive(channel, message);
                } catch (Exception e) {
                    e.printStackTrace();
                }
            }
        }
    }
}
