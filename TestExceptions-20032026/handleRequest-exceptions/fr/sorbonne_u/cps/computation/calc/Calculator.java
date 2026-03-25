package fr.sorbonne_u.cps.computation.calc;

// Copyright Jacques Malenfant, Sorbonne Universite.
// Jacques.Malenfant@lip6.fr
//
// This software is a computer program whose purpose is to provide a
// basic component programming model to program with components
// distributed applications in the Java programming language.
//
// This software is governed by the CeCILL-C license under French law and
// abiding by the rules of distribution of free software.  You can use,
// modify and/ or redistribute the software under the terms of the
// CeCILL-C license as circulated by CEA, CNRS and INRIA at the following
// URL "http://www.cecill.info".
//
// As a counterpart to the access to the source code and  rights to copy,
// modify and redistribute granted by the license, users are provided only
// with a limited warranty  and the software's author,  the holder of the
// economic rights,  and the successive licensors  have only  limited
// liability. 
//
// In this respect, the user's attention is drawn to the risks associated
// with loading,  using,  modifying and/or developing or reproducing the
// software by the user in light of its specific status of free software,
// that may mean  that it is complicated to manipulate,  and  that  also
// therefore means  that it is reserved for developers  and  experienced
// professionals having in-depth computer knowledge. Users are therefore
// encouraged to load and test the software's suitability as regards their
// requirements in conditions enabling the security of their systems and/or 
// data to be ensured and,  more generally, to use and operate it in the 
// same conditions as regards security. 
//
// The fact that you are presently reading this means that you have had
// knowledge of the CeCILL-C license and that you accept its terms.

import fr.sorbonne_u.components.AbstractComponent;
import fr.sorbonne_u.components.annotations.OfferedInterfaces;
import fr.sorbonne_u.components.exceptions.ComponentShutdownException;
import fr.sorbonne_u.cps.computation.calc.connection.CalculatorServicesInboundPort;
import fr.sorbonne_u.cps.computation.calc.exceptions.NegativeResultException;
import fr.sorbonne_u.cps.computation.calc.interfaces.CalculatorServicesCI;
import fr.sorbonne_u.exceptions.PreconditionException;

// -----------------------------------------------------------------------------
/**
 * The class <code>Calculator</code> implements simple computation services to
 * illustrate the use of exceptions in synchronous calls through
 * {@code handleRequest}.
 *
 * <p><strong>Description</strong></p>
 * 
 * <p><strong>Implementation Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p><strong>Invariants</strong></p>
 * 
 * <pre>
 * invariant	{@code true}	// no more invariant
 * </pre>
 * 
 * <p>Created on : 2026-03-22</p>
 * 
 * @author	<a href="mailto:Jacques.Malenfant@lip6.fr">Jacques Malenfant</a>
 */
// -----------------------------------------------------------------------------
@OfferedInterfaces(offered = {CalculatorServicesCI.class})
// -----------------------------------------------------------------------------
public class		Calculator
extends		AbstractComponent
{
	// -------------------------------------------------------------------------
	// Constants and variables
	// -------------------------------------------------------------------------

	/** port offering the component interface {@code CalculatorServicesCI}.	*/
	protected CalculatorServicesInboundPort inboundPort;

	// -------------------------------------------------------------------------
	// Constructors
	// -------------------------------------------------------------------------

	/**
	 * create a calculator component offering the component interface
	 * {@code CalculatorServicesCI} through an inbound port with URI
	 * {@code portURI}.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code true}	// no precondition.
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param portURI		URI of the port offering the component interface {@code CalculatorServicesCI}.
	 * @throws Exception	<i>to do</i>.
	 */
	protected		Calculator(String portURI) throws Exception
	{
		super(1, 0) ;

		this.inboundPort = new CalculatorServicesInboundPort(portURI, this);
		this.inboundPort.publishPort();
	}

	// -------------------------------------------------------------------------
	// Life-cycle methods
	// -------------------------------------------------------------------------

	/**
	 * @see fr.sorbonne_u.components.AbstractComponent#shutdown()
	 */
	@Override
	public void		shutdown() throws ComponentShutdownException
	{
		try {
			this.inboundPort.unpublishPort() ;
		} catch (Exception e) {
			throw new ComponentShutdownException(e) ;
		}
		super.shutdown();
	}

	// -------------------------------------------------------------------------
	// Service methods
	// -------------------------------------------------------------------------

	/**
	 * return the addition of {@code x} and {@code y}.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code x >= 0}
	 * pre	{@code y >= 0}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param x					first parameter.
	 * @param y					second parameter.
	 * @return					the addition of {@code x} and {@code y}.
	 * @throws AssertionError	when a precondition is violated.
	 */
	public double	additionService(double x, double y)
	throws AssertionError	// reminder (error)
	{
		assert	x >= 0 : new PreconditionException("x >= 0");
		assert	y >= 0 : new PreconditionException("y >= 0");

		return x + y;
	}

	/**
	 * return the subtraction of {@code y} from {@code x}.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code x >= 0}
	 * pre	{@code y >= 0}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param x							first parameter.
	 * @param y							second parameter.
	 * @return							the subtraction of {@code y} from {@code x}.
	 * @throws AssertionError			when a precondition is violated.
	 * @throws NegativeResultException	when the result of the subtraction is negative.
	 */
	public double	subtractionService(double x, double y)
	throws	AssertionError,			// reminder (error)
			NegativeResultException	// mandatory (service exception)
	{
		assert	x >= 0 : new PreconditionException("x >= 0");
		assert	y >= 0 : new PreconditionException("y >= 0");

		if (y > x) {
			throw new NegativeResultException("y > x");
		}
		return x - y;
	}

	/**
	 * return the multiplication of {@code x} and {@code y}.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code x >= 0}
	 * pre	{@code y >= 0}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param x					first parameter.
	 * @param y					second parameter.
	 * @return					the multiplication of {@code x} and {@code y}.
	 * @throws AssertionError	when a precondition is violated.
	 */
	public double	multiplicationService(double x, double y)
	throws AssertionError	// reminder (error)
	{
		assert	x >= 0 : new PreconditionException("x >= 0");
		assert	y >= 0 : new PreconditionException("y >= 0");

		return x * y;
	}

	/**
	 * return the division of {@code x} by {@code y}.
	 * 
	 * <p><strong>Contract</strong></p>
	 * 
	 * <pre>
	 * pre	{@code x >= 0}
	 * pre	{@code y >= 0}
	 * post	{@code true}	// no postcondition.
	 * </pre>
	 *
	 * @param x							first parameter.
	 * @param y							second parameter.
	 * @return							the division of {@code x} by {@code y}.
	 * @throws AssertionError			when a precondition is violated.
	 * @throws IllegalArgumentException	when {@code y} is 0.
	 */
	public double	divisionService(double x, double y)
	throws	AssertionError,				// reminder (error)
			IllegalArgumentException	// reminder (run time)
	{
		assert	x >= 0 : new PreconditionException("x >= 0");
		assert	y >= 0 : new PreconditionException("y >= 0");

		if (y == 0.0) {
			throw new IllegalArgumentException("y != 0.0"); 
		}
		return x / y;
	}
}
// -----------------------------------------------------------------------------
