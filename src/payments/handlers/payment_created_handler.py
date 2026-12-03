"""
Handler: Payment Created
SPDX-License-Identifier: LGPL-3.0-or-later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""
from typing import Dict, Any
import config
from db import get_redis_conn
from event_management.base_handler import EventHandler
from orders.commands.order_event_producer import OrderEventProducer
from orders.commands.write_order import modify_order

class PaymentCreatedHandler(EventHandler):
    """Handles PaymentCreated events"""
    
    def __init__(self):
        self.order_producer = OrderEventProducer()
        super().__init__()
    
    def get_event_type(self) -> str:
        """Get event type name"""
        return "PaymentCreated"
    
    def handle(self, event_data: Dict[str, Any]) -> None:
        """Execute every time the event is published"""
        # Le paiement a été créé : on l'associe à la commande (MySQL + Redis), puis la saga est terminée.
        try:
            order_id = event_data['order_id']
            payment_id = event_data['payment_id']

            # MySQL : modify_order marque la commande payée et enregistre son payment_link
            if not modify_order(order_id, True, payment_id):
                raise Exception(f"La mise à jour de la commande {order_id} avec le paiement {payment_id} a échoué.")

            # Même format de lien que celui enregistré par modify_order
            event_data["payment_link"] = f"http://api-gateway:8080/payments-api/payments/process/{payment_id}"

            # Redis : garder le modèle de lecture à jour (même logique que OrderController.update_order)
            r = get_redis_conn()
            if r.exists(f"order:{order_id}"):
                r.hset(f"order:{order_id}", mapping={
                    "is_paid": str(True),
                    "payment_link": event_data["payment_link"]
                })

            # Si l'operation a réussi, déclenchez SagaCompleted.
            event_data['event'] = "SagaCompleted"
            self.logger.debug(f"payment_link={event_data['payment_link']}")

        except Exception as e:
            # La commande n'a pas pu être associée au paiement : on passe à la compensation (état CREATE_PAYMENT -> INCREASE_STOCK)
            self.logger.error(f"PaymentCreated a échoué : {e}")
            event_data['event'] = "PaymentCreationFailed"
            event_data['error'] = str(e)
        finally:
            OrderEventProducer().get_instance().send(config.KAFKA_TOPIC, value=event_data)