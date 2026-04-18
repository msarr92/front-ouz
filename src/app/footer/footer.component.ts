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

  socialLinks = [
    { icon: 'fab fa-facebook-f', url: 'https://facebook.com', color: '#1877f2' },
    { icon: 'fab fa-instagram', url: 'https://instagram.com', color: '#e4405f' },
    { icon: 'fab fa-twitter', url: 'https://twitter.com', color: '#1da1f2' },
    { icon: 'fab fa-linkedin-in', url: 'https://linkedin.com', color: '#0077b5' },
    { icon: 'fab fa-youtube', url: 'https://youtube.com', color: '#ff0000' }
  ];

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
