package fr.sorbonne_u.cps.pubsub.plugins.interfaces;

import fr.sorbonne_u.components.PluginI;
import fr.sorbonne_u.cps.pubsub.exceptions.AlreadyExistingChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.ChannelQuotaExceededException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnauthorisedClientException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownChannelException;
import fr.sorbonne_u.cps.pubsub.exceptions.UnknownClientException;

public interface PrivilegedClientI extends PluginI {

	public boolean hasCreatedChannel(String channel) throws UnknownClientException, UnknownChannelException;

	public boolean channelQuotaReached() throws UnknownClientException;

	public void createChannel(String channel, String autorisedUsers)
			throws UnknownClientException, AlreadyExistingChannelException, ChannelQuotaExceededException;

	public boolean isAuthorisedUser(String channel, String uri) throws UnknownClientException, UnknownChannelException;

	public void modifyAuthorisedUser(String channel, String autorisedUsers)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException;

	public void destroyChannel(String channel)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException;

	public void destroyChannelNow(String channel)
			throws UnknownClientException, UnknownChannelException, UnauthorisedClientException;
}