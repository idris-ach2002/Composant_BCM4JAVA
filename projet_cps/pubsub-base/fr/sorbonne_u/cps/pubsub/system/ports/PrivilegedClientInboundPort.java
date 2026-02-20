package fr.sorbonne_u.cps.pubsub.system.ports;

import java.rmi.RemoteException;
import java.util.ArrayList;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownIdentifierException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PrivilegedClientCI;

public class PrivilegedClientInboundPort extends ClientInboundPort implements PrivilegedClientCI {

    public PrivilegedClientInboundPort(String uri, ComponentI owner) throws Exception {
        super(uri, owner);
    }

    @Override
    public boolean channelExists(String channel) throws RemoteException {
        try {
            ((PrivilegedClientCI) this.getConnector()).channelExists(channel);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Override
    public boolean channelQuotaReached(String receptionPortURI) throws RemoteException, UnknownIdentifierException {
        try {
            ((PrivilegedClientCI) this.getConnector()).channelQuotaReached(receptionPortURI);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Override
    public void createChannel(String receptionPortURI, String channel) throws RemoteException,
            UnknownIdentifierException, AlreadyExistingChannelException, ChannelQuotaExceededException {
        try {
            ((PrivilegedClientCI) this.getConnector()).createChannel(receptionPortURI, channel);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Override
    public void destroyChannel(String receptionPortURI, String channel)
            throws RemoteException, UnknownIdentifierException, UnknownChannelException {
        try {
            ((PrivilegedClientCI) this.getConnector()).destroyChannel(receptionPortURI, channel);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Override
    public void destroyChannelNow(String receptionPortURI, String channel)
            throws RemoteException, UnknownIdentifierException, UnknownChannelException {
        try {
            ((PrivilegedClientCI) this.getConnector()).destroyChannelNow(receptionPortURI, channel);
        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    @Override
    public void publish(String receptionPortURI, String channel, MessageI message)
            throws RemoteException, UnknownChannelException {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'publish'");
    }

    @Override
    public void publish(String receptionPortURI, String channel, ArrayList<MessageI> messages)
            throws RemoteException, UnknownChannelException {
        // TODO Auto-generated method stub
        throw new UnsupportedOperationException("Unimplemented method 'publish'");
    }

}