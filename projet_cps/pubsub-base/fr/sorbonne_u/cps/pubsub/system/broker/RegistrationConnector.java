package fr.sorbonne_u.cps.pubsub.system.broker;

import fr.sorbonne_u.components.connectors.AbstractConnector;
import fr.sorbonne_u.cps.pubsub.interfaces.MessageFilterI;
import fr.sorbonne_u.cps.pubsub.interfaces.RegistrationCI;

/**
 * The class <code>RegistrationConnector</code> documents the role played by this type
 * in the CPS component-based publish/subscribe application.
 *
 * <p><strong>Description</strong></p>
 *
 * <p>This type is part of the documented project sources and follows the
 * contract-oriented documentation style used by the provided interfaces.</p>
 *
 * <p><strong>Implementation Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no implementation invariant.
 * </pre>
 *
 * <p><strong>Invariants</strong></p>
 *
 * <pre>
 * invariant	{@code true}	// no invariant.
 * </pre>
 */
public class RegistrationConnector extends AbstractConnector implements RegistrationCI {

	/**
	 * Implementation of the inherited <code>registered</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public boolean registered(String receptionPortURI) throws Exception {
		return ((RegistrationCI) this.offering).registered(receptionPortURI);
	}

	/**
	 * Implementation of the inherited <code>registered</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param rc	the rc used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public boolean registered(String receptionPortURI, RegistrationClass rc) throws Exception {
		return ((RegistrationCI) this.offering).registered(receptionPortURI, rc);
	}

	/**
	 * Implementation of the inherited <code>register</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param rc	the rc used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public String register(String receptionPortURI, RegistrationClass rc) throws Exception {
		return ((RegistrationCI) this.offering).register(receptionPortURI, rc);
	}

	/**
	 * Implementation of the inherited <code>modifyServiceClass</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param rc	the rc used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public String modifyServiceClass(String receptionPortURI, RegistrationClass rc) throws Exception {
		return ((RegistrationCI) this.offering).modifyServiceClass(receptionPortURI, rc);
	}

	/**
	 * Implementation of the inherited <code>unregister</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void unregister(String receptionPortURI) throws Exception {
		((RegistrationCI) this.offering).unregister(receptionPortURI);
	}

	/**
	 * Implementation of the inherited <code>channelExist</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public boolean channelExist(String channel) throws Exception {
		return ((RegistrationCI) this.offering).channelExist(channel);
	}

	/**
	 * Implementation of the inherited <code>channelAuthorised</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public boolean channelAuthorised(String receptionPortURI, String channel) throws Exception {
		return ((RegistrationCI) this.offering).channelAuthorised(receptionPortURI, channel);
	}

	/**
	 * Implementation of the inherited <code>subscribed</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @return	the result produced by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public boolean subscribed(String receptionPortURI, String channel) throws Exception {
		return ((RegistrationCI) this.offering).subscribed(receptionPortURI, channel);
	}

	/**
	 * Implementation of the inherited <code>subscribe</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param filter	the filter used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void subscribe(String receptionPortURI, String channel, MessageFilterI filter) throws Exception {
		((RegistrationCI) this.offering).subscribe(receptionPortURI, channel, filter);
	}

	/**
	 * Implementation of the inherited <code>unsubscribe</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void unsubscribe(String receptionPortURI, String channel) throws Exception {
		((RegistrationCI) this.offering).unsubscribe(receptionPortURI, channel);
	}

	/**
	 * Implementation of the inherited <code>modifyFilter</code> operation.
	 *
	 * <p><strong>Contract</strong></p>
	 *
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param receptionPortURI	the reception port uri used by this operation.
	 * @param channel	the channel used by this operation.
	 * @param filter	the filter used by this operation.
	 * @throws Exception	if the operation cannot be completed.
	 */
	@Override
	public void modifyFilter(String receptionPortURI, String channel, MessageFilterI filter) throws Exception {
		 ((RegistrationCI) this.offering).modifyFilter(receptionPortURI, channel, filter);
	}
}
