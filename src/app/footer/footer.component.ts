import { Component } from '@angular/core';
import { CommonModule } from '@angular/common';

@Component({
  selector: 'app-footer',
  standalone: true,
  imports: [CommonModule],
  templateUrl: './footer.component.html',
  styleUrls: ['./footer.component.css']
})
export class FooterComponent {
  currentYear = new Date().getFullYear();


  quickLinks = [
    { name: 'Accueil', link: 'accueil' },
    { name: 'Services', link: 'services' },
    { name: 'À propos', link: 'apropos' },
    { name: 'Galerie', link: 'galerie' },
    { name: 'Contact', link: 'contact' }
  ];

  services = [
    'Nettoyage moquettes',
    'Nettoyage fauteuils',
    'Nettoyage voitures',
    'Traitement anti-taches',
    'Désinfection',
    'Protection'
  ];

  scrollTo(section: string): void {
    const element = document.getElementById(section);
    if (element) {
      element.scrollIntoView({ behavior: 'smooth', block: 'start' });
    }
  }
}
