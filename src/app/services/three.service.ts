import { Injectable, ElementRef, Inject, PLATFORM_ID } from '@angular/core';
import { isPlatformBrowser } from '@angular/common';
import * as THREE from 'three';

@Injectable({
  providedIn: 'root'
})
export class ThreeService {
  private scene!: THREE.Scene;
  private camera!: THREE.PerspectiveCamera;
  private renderer!: THREE.WebGLRenderer;
  private particles!: THREE.Points;
  private vacuumModel!: THREE.Group;
  private mouseX = 0;
  private mouseY = 0;
  private animationId: number | null = null;

  constructor(@Inject(PLATFORM_ID) private platformId: Object) { }

  initThree(canvasRef: ElementRef<HTMLCanvasElement>): void {
    // Vérifier si on est dans le navigateur
    if (!isPlatformBrowser(this.platformId)) {
      return;
    }

    try {
      // Création de la scène
      this.scene = new THREE.Scene();
      this.scene.background = null; // Transparent pour voir le fond de la page
      this.scene.fog = new THREE.FogExp2(0x000000, 0.001);

      // Création de la caméra
      this.camera = new THREE.PerspectiveCamera(
        75,
        window.innerWidth / window.innerHeight,
        0.1,
        1000
      );
      this.camera.position.z = 30;
      this.camera.position.y = 5;

      // Création du renderer
      this.renderer = new THREE.WebGLRenderer({
        canvas: canvasRef.nativeElement,
        alpha: true,
        antialias: true
      });
      this.renderer.setSize(window.innerWidth, window.innerHeight);
      this.renderer.setPixelRatio(window.devicePixelRatio);
      this.renderer.setClearColor(0x000000, 0);

      // Ajout des particules
      this.createParticles();

      // Ajout du modèle d'aspirateur 3D
      this.createVacuumModel();

      // Animation
      this.animate();

      // Gestion du redimensionnement
      window.addEventListener('resize', () => this.onWindowResize());

      // Gestion de la souris pour l'interaction
      document.addEventListener('mousemove', (event) => {
        this.mouseX = (event.clientX / window.innerWidth) * 2 - 1;
        this.mouseY = (event.clientY / window.innerHeight) * 2 - 1;
      });
    } catch (error) {
      console.error('Erreur lors de l\'initialisation de Three.js:', error);
    }
  }

  private createParticles(): void {
    const particlesGeometry = new THREE.BufferGeometry();
    const particlesCount = 2000;
    const posArray = new Float32Array(particlesCount * 3);

    for (let i = 0; i < particlesCount * 3; i += 3) {
      posArray[i] = (Math.random() - 0.5) * 100;
      posArray[i + 1] = (Math.random() - 0.5) * 60;
      posArray[i + 2] = (Math.random() - 0.5) * 50;
    }

    particlesGeometry.setAttribute('position', new THREE.BufferAttribute(posArray, 3));

    const particlesMaterial = new THREE.PointsMaterial({
      size: 0.1,
      color: 0x8b5cf6,
      transparent: true,
      opacity: 0.6,
      blending: THREE.AdditiveBlending
    });

    this.particles = new THREE.Points(particlesGeometry, particlesMaterial);
    this.scene.add(this.particles);
  }

  private createVacuumModel(): void {
    this.vacuumModel = new THREE.Group();

    // Corps principal de l'aspirateur
    const bodyGeometry = new THREE.CylinderGeometry(1.5, 1.5, 2, 32);
    const bodyMaterial = new THREE.MeshStandardMaterial({
      color: 0x8b5cf6,
      metalness: 0.7,
      roughness: 0.3,
      emissive: 0x4c1d95,
      emissiveIntensity: 0.2
    });
    const body = new THREE.Mesh(bodyGeometry, bodyMaterial);
    body.castShadow = true;
    body.receiveShadow = true;
    this.vacuumModel.add(body);

    // Tête de l'aspirateur
    const headGeometry = new THREE.BoxGeometry(2.5, 0.3, 1.8);
    const headMaterial = new THREE.MeshStandardMaterial({
      color: 0x6d28d9,
      metalness: 0.5,
      roughness: 0.4
    });
    const head = new THREE.Mesh(headGeometry, headMaterial);
    head.position.set(0, -1.2, 0.8);
    head.castShadow = true;
    this.vacuumModel.add(head);

    // Roues
    const wheelGeometry = new THREE.SphereGeometry(0.4, 32, 32);
    const wheelMaterial = new THREE.MeshStandardMaterial({
      color: 0x1f2937,
      metalness: 0.8,
      roughness: 0.2
    });

    const wheelLeft = new THREE.Mesh(wheelGeometry, wheelMaterial);
    wheelLeft.position.set(-1, -1, -0.8);
    this.vacuumModel.add(wheelLeft);

    const wheelRight = new THREE.Mesh(wheelGeometry, wheelMaterial);
    wheelRight.position.set(1, -1, -0.8);
    this.vacuumModel.add(wheelRight);

    // Tube
    const tubeGeometry = new THREE.CylinderGeometry(0.2, 0.2, 1.5, 8);
    const tubeMaterial = new THREE.MeshStandardMaterial({
      color: 0x9ca3af,
      metalness: 0.9,
      roughness: 0.1
    });
    const tube = new THREE.Mesh(tubeGeometry, tubeMaterial);
    tube.position.set(0, 0.8, -1);
    tube.rotation.x = 0.5;
    this.vacuumModel.add(tube);

    // Particules autour de l'aspirateur
    const glowGeometry = new THREE.SphereGeometry(2, 32, 32);
    const glowMaterial = new THREE.MeshBasicMaterial({
      color: 0x8b5cf6,
      transparent: true,
      opacity: 0.1,
      side: THREE.BackSide
    });
    const glow = new THREE.Mesh(glowGeometry, glowMaterial);
    this.vacuumModel.add(glow);

    this.vacuumModel.position.y = -5;
    this.vacuumModel.castShadow = true;
    this.scene.add(this.vacuumModel);

    // Ajout d'étoiles scintillantes
    const starGeometry = new THREE.BufferGeometry();
    const starCount = 500;
    const starPositions = new Float32Array(starCount * 3);
    for (let i = 0; i < starCount * 3; i += 3) {
      starPositions[i] = (Math.random() - 0.5) * 200;
      starPositions[i + 1] = (Math.random() - 0.5) * 100;
      starPositions[i + 2] = (Math.random() - 0.5) * 100 - 50;
    }
    starGeometry.setAttribute('position', new THREE.BufferAttribute(starPositions, 3));
    const starMaterial = new THREE.PointsMaterial({
      size: 0.05,
      color: 0xffffff,
      transparent: true,
      opacity: 0.8
    });
    const stars = new THREE.Points(starGeometry, starMaterial);
    this.scene.add(stars);

    // Animation des étoiles
    function animateStars() {
      stars.rotation.y += 0.0005;
      stars.rotation.x += 0.0003;
      requestAnimationFrame(animateStars);
    }
    animateStars();

    // Ajout de lumière
    const ambientLight = new THREE.AmbientLight(0x404040);
    this.scene.add(ambientLight);

    const directionalLight = new THREE.DirectionalLight(0xffffff, 1);
    directionalLight.position.set(5, 10, 7);
    directionalLight.castShadow = true;
    this.scene.add(directionalLight);

    const backLight = new THREE.PointLight(0x8b5cf6, 0.5);
    backLight.position.set(0, 0, -5);
    this.scene.add(backLight);

    const fillLight = new THREE.PointLight(0xffffff, 0.3);
    fillLight.position.set(3, 2, 4);
    this.scene.add(fillLight);
  }

  private animate(): void {
    if (!this.scene || !this.camera || !this.renderer) return;

    this.animationId = requestAnimationFrame(() => this.animate());

    // Animation des particules
    if (this.particles) {
      this.particles.rotation.y += 0.0005;
      this.particles.rotation.x += 0.0003;
    }

    // Animation de l'aspirateur
    if (this.vacuumModel) {
      this.vacuumModel.rotation.y = this.mouseX * 0.5;
      this.vacuumModel.rotation.x = this.mouseY * 0.3;
      this.vacuumModel.position.y = -5 + Math.sin(Date.now() * 0.001) * 0.2;
    }

    // Mouvement de la caméra
    this.camera.position.x += (this.mouseX * 0.5 - this.camera.position.x) * 0.05;
    this.camera.position.y += (-this.mouseY * 0.3 - this.camera.position.y) * 0.05;
    this.camera.lookAt(0, 0, 0);

    this.renderer.render(this.scene, this.camera);
  }

  private onWindowResize(): void {
    if (!this.camera || !this.renderer) return;

    this.camera.aspect = window.innerWidth / window.innerHeight;
    this.camera.updateProjectionMatrix();
    this.renderer.setSize(window.innerWidth, window.innerHeight);
  }

  // Nettoyer les ressources Three.js
  dispose(): void {
    if (this.animationId) {
      cancelAnimationFrame(this.animationId);
    }

    if (this.renderer) {
      this.renderer.dispose();
    }

    window.removeEventListener('resize', () => this.onWindowResize());
  }
}
