package fr.sorbonne_u.cps.pubsub.system.distributed;

import fr.sorbonne_u.components.cvm.AbstractCVM;
import fr.sorbonne_u.cps.pubsub.system.broker.Broker;

/** Utility methods to build stable, globally unique port URIs for distributed brokers. */
public final class DistributedBrokerPortURIs {
	/**
	 * Create an instance of <code>DistributedBrokerPortURIs</code>.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code getClass() == DistributedBrokerPortURIs.class}
	 * </pre>
	 *
	 */
	private DistributedBrokerPortURIs() {}

	/**
	 * Return the registration port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code brokerId != null && !brokerId.isEmpty()}
	 * post	{@code return == "broker-registration-" + brokerId}
	 * </pre>
	 *
	 * @param brokerId	the broker id used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static String registrationPortURI(String brokerId) {
		return "broker-registration-" + brokerId;
	}

	/**
	 * Return the publishing port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code brokerId != null && !brokerId.isEmpty()}
	 * post	{@code return == "broker-publishing-" + brokerId}
	 * </pre>
	 *
	 * @param brokerId	the broker id used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static String publishingPortURI(String brokerId) {
		return "broker-publishing-" + brokerId;
	}

	/**
	 * Return the privileged port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code brokerId != null && !brokerId.isEmpty()}
	 * post	{@code return == "broker-privileged-" + brokerId}
	 * </pre>
	 *
	 * @param brokerId	the broker id used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static String privilegedPortURI(String brokerId) {
		return "broker-privileged-" + brokerId;
	}

	/**
	 * Return the gossip receiver port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code brokerId != null && !brokerId.isEmpty()}
	 * post	{@code return == "broker-gossip-in-" + brokerId}
	 * </pre>
	 *
	 * @param brokerId	the broker id used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static String gossipReceiverPortURI(String brokerId) {
		return "broker-gossip-in-" + brokerId;
	}

	/**
	 * Return the gossip outbound port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code fromBrokerId != null && !fromBrokerId.isEmpty()}
	 * pre	{@code toBrokerId != null && !toBrokerId.isEmpty()}
	 * post	{@code return == "broker-gossip-out-" + fromBrokerId + "-to-" + toBrokerId}
	 * </pre>
	 *
	 * @param fromBrokerId	the from broker id used by this operation.
	 * @param toBrokerId	the to broker id used by this operation.
	 * @return	the result produced by this operation.
	 */
	public static String gossipOutboundPortURI(String fromBrokerId, String toBrokerId) {
		return "broker-gossip-out-" + fromBrokerId + "-to-" + toBrokerId;
	}

	/**
	 * Return the local registration port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public static String localRegistrationPortURI() {
		try {
			return registrationPortURI(AbstractCVM.getThisJVMURI());
		} catch (Throwable t) {
			return Broker.registrationPortURI();
		}
	}

	/**
	 * Return the local publishing port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public static String localPublishingPortURI() {
		try {
			return publishingPortURI(AbstractCVM.getThisJVMURI());
		} catch (Throwable t) {
			return Broker.publishingPortURI();
		}
	}

	/**
	 * Return the local privileged port uri value computed by this operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code return != null}
	 * </pre>
	 *
	 * @return	the result produced by this operation.
	 */
	public static String localPrivilegedPortURI() {
		try {
			return privilegedPortURI(AbstractCVM.getThisJVMURI());
		} catch (Throwable t) {
			return Broker.privilegedPortURI();
		}
	}
}
