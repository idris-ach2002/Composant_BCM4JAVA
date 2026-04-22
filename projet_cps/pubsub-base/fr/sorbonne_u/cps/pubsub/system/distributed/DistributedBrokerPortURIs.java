package fr.sorbonne_u.cps.pubsub.system.distributed;

import fr.sorbonne_u.components.cvm.AbstractCVM;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;

/**
 * Utility methods to build stable, globally unique port URIs for distributed
 * brokers.
 */
public final class DistributedBrokerPortURIs {
	private DistributedBrokerPortURIs() {
	}

	public static String registrationPortURI(String brokerId) {
		return "broker-registration-" + brokerId;
	}

	public static String publishingPortURI(String brokerId) {
		return "broker-publishing-" + brokerId;
	}

	public static String privilegedPortURI(String brokerId) {
		return "broker-privileged-" + brokerId;
	}

	public static String gossipReceiverPortURI(String brokerId) {
		return "broker-gossip-in-" + brokerId;
	}

	public static String gossipOutboundPortURI(String fromBrokerId, String toBrokerId) {
		return "broker-gossip-out-" + fromBrokerId + "-to-" + toBrokerId;
	}

	public static String localRegistrationPortURI() {
		try {
			return registrationPortURI(AbstractCVM.getThisJVMURI());
		} catch (Throwable t) {
			return Broker.registrationPortURI();
		}
	}

	public static String localPublishingPortURI() {
		try {
			return publishingPortURI(AbstractCVM.getThisJVMURI());
		} catch (Throwable t) {
			return Broker.publishingPortURI();
		}
	}

	public static String localPrivilegedPortURI() {
		try {
			return privilegedPortURI(AbstractCVM.getThisJVMURI());
		} catch (Throwable t) {
			return Broker.privilegedPortURI();
		}
	}
}
