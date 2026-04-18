import { Injectable } from '@angular/core';

@Injectable({
  providedIn: 'root'
})
export class ImageService {

  constructor() { }

  // Chemins vers vos images locales pour la section Services
  getServiceImages() {
    return {
      // Remplacez ces chemins par vos images locales
      moquette: 'assets/images/services/moquette.jpg',
      fauteuil: 'assets/images/services/fauteuille.jpg',
      voiture: 'assets/images/services/voiture.jpg'
    };
  }

    getAboutImage(): string {
    return '/assets/images/about/team.jpg'; // Chemin vers votre image d'équipe
  }

}
