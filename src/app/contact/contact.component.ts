import { Component } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';

@Component({
  selector: 'app-contact',
  standalone: true,
  imports: [CommonModule, FormsModule],
  templateUrl: './contact.component.html',
  styleUrls: ['./contact.component.css']
})
export class ContactComponent {
  contactInfo = {
    name: '',
    email: '',
    message: ''
  };

  isSubmitting = false;
  submitSuccess = false;
  submitError = false;
window: any;

  onSubmit(): void {
    this.isSubmitting = true;
    this.submitSuccess = false;
    this.submitError = false;

    // Simulation d'envoi de formulaire
    setTimeout(() => {
      console.log('Formulaire soumis:', this.contactInfo);
      this.submitSuccess = true;
      this.isSubmitting = false;
      this.contactInfo = { name: '', email: '', message: '' };

      // Masquer le message de succès après 5 secondes
      setTimeout(() => {
        this.submitSuccess = false;
      }, 5000);
    }, 1500);
  }

  openWhatsApp(): void {
    window.open('https://wa.me/221781234567?text=Bonjour%20Sama%20Nourou%20Company,%20je%20souhaite%20obtenir%20un%20devis%20pour%20vos%20services.', '_blank');
  }

  callPhone(): void {
    window.location.href = 'tel:+221 78 680 27 60';
  }

  // AJOUTEZ CETTE MÉTHODE pour Google Maps
  openGoogleMaps(): void {
    window.open('https://maps.app.goo.gl/PhanKdmDLKDfyHbF7?g_st=ic', '_blank');
  }

  // Alternative avec plusieurs options de carte
  openMap(): void {
    // Option 1: Google Maps
    window.open('https://maps.app.goo.gl/PhanKdmDLKDfyHbF7?g_st=ic', '_blank');

    // Option 2: Si vous voulez une adresse spécifique
    // const address = 'Dakar, Sénégal';
    // window.open(`https://www.google.com/maps/search/?api=1&query=${encodeURIComponent(address)}`, '_blank');
  }

}
