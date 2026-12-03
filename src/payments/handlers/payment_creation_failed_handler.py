"""
Handler: Payment Creation Failed
SPDX-License-Identifier: LGPL-3.0-or-later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""
from typing import Dict, Any
import config
from db import get_sqlalchemy_session
from event_management.base_handler import EventHandler
from orders.commands.order_event_producer import OrderEventProducer
from stocks.commands.write_stock import check_in_items_to_stock


class PaymentCreationFailedHandler(EventHandler):
    """Handles PaymentCreationFailed events"""
    
    def __init__(self):
        self.order_producer = OrderEventProducer()
        super().__init__()
    
    def get_event_type(self) -> str:
        """Get event type name"""
        return "PaymentCreationFailed"
    
    def handle(self, event_data: Dict[str, Any]) -> None:
        """Execute every time the event is published"""
        # Le paiement a échoué : compensation de DecreaseStock = remettre les articles en stock (inverse de OrderCreatedHandler).
        session = get_sqlalchemy_session()
        try:
            check_in_items_to_stock(session, event_data['order_items'])
            session.commit()
        except Exception as e:
            session.rollback()
            # Pas de rollback sur les rollbacks : on note l'erreur et on continue la compensation (suppression de la commande).
            self.logger.error(f"La remise en stock de la commande {event_data.get('order_id')} a échoué : {e}")
            event_data['error'] = str(e)
        finally:
            session.close()
            # Dans tous les cas, déclenchez StockIncreased pour passer à l'annulation de la commande.
            event_data['event'] = "StockIncreased"
            OrderEventProducer().get_instance().send(config.KAFKA_TOPIC, value=event_data)