package fr.sorbonne_u.cps.pubsub.system;

import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.Future;

import fr.sorbonne_u.components.ComponentI;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageI;
import fr.sorbonne_u.cps.pubsub.interfaces.PublicationSubscriptionUserI;

public class PublicationSubscriptionUser implements PublicationSubscriptionUserI {
	private ArrayList<ComponentI> subscribers;

	@Override
	public boolean registered() {
		return false;
	}

	@Override
	public void register() {
		
	}

	@Override
	public void unregister() {
		
	}

	@Override
	public boolean channelExists(String channel) {
		return false;
	}

	@Override
	public boolean subscribed(String channel) throws UnknownChannelException {
		return false;
	}

	@Override
	public void subscribe(String channel, MessageFilterI filter) throws UnknownChannelException {
		
	}

	@Override
	public void unsubscribe(String channel) throws UnknownChannelException {
		// TODO Auto-generated method stub
		
	}

	@Override
	public void modifyFilter(String channel, MessageFilterI filter) throws UnknownChannelException {
		// TODO Auto-generated method stub
		
	}

	@Override
	public void publish(String channel, MessageI message) throws UnknownChannelException {
		// TODO Auto-generated method stub
		
	}

	@Override
	public void receive(String channel, MessageI message) {
		// TODO Auto-generated method stub
		
	}

	@Override
	public MessageI waitForNextMessage(String channel) {
		// TODO Auto-generated method stub
		return null;
	}

	@Override
	public Future<MessageI> getNextMessage(String channel) {
		// TODO Auto-generated method stub
		return null;
	}

	@Override
	public MessageI waitForNextMessage(String channel, Duration d) {
		// TODO Auto-generated method stub
		return null;
	}

}
